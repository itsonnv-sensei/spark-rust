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

import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Biểu thức chính quy chạy bằng Rust phải cho kết quả và lỗi giống Spark từng byte. */
class RegexSuite extends NativeEngineTestBase {

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private val ansiOff: (String, String) = SQLConf.ANSI_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def hx(hex: String): Array[Byte] =
    hex.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray

  // Viết giá trị thành hằng chuỗi SQL, mẫu trong file này giữ đúng cú pháp Java.
  private def lit(value: String): String =
    "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

  // Byte sai UTF-8 xen với chữ, số và dấu phân cách.
  private val broken: Seq[Any] = Seq(
    "80", "ff6162", "61ff62", "6162ff", "c3", "61e282", "f09f98", "c328", "eda080", "c0af",
    "312cff2c32", "3039ff3132333435363738", "612080ff2062", "efbfbdff", "e2822c80",
    "0aff0a").map(hx)

  // Dữ liệu giống thực tế: số điện thoại, email, mã đơn, ngày, danh sách.
  private val business: Seq[Any] = Seq(
    "0912345678", "+84912345678", "84 912 345 678", "(024) 3825-1234", "0912.345.678",
    "091234567", "a.nguyen@example.com", "user+tag@example.co", "bad@@mail", "@example.com",
    "DH-2024-000123", "DH-24-1", "ORD_00045_VN", "INV#778899", "2024-01-31", "31/01/2024",
    "2024-1-5 08:09:10", "a,b,c", "a, b ,c,,", ",,", "x|y||z", "k1=v1;k2=v2", "  nhiều   chỗ  ",
    "tab\there", "Nguyễn Văn Sơn", "Đơn hàng số 42: đã giao", "giá 1.250.000đ", "😀 ok 🎉",
    "abc123def456", "!@#$%^&*()", "[x](y){z}", "a\\b\\c", "51A-123.45", "192.168.1.10",
    "https://example.com/a/b?q=1&r=2", "0123456789012")

  private val terminators: Seq[String] = Seq("\n", "\r\n", "\r", "\u0085", "\u2028", "\u2029")

  private val lines: Seq[Any] = terminators.flatMap { t =>
    Seq(s"abc$t", s"ab${t}cd", s"0912345678$t", s"a,b$t", t, s"a$t$t")
  } ++ Seq("abc\n\r", "a\u000Bb\fc", "a\u00a0b\u3000c")

  private val tricky: Seq[Any] = Seq(
    "", " ", "a", "A", "aaaa", "aaab", "abab", "abcabc", "ab", "ac", "abc", "xbx", "b",
    "aa bb aa", "foo.bar", "a.*b", "(a)", "a|b", "a{2}", "a}", "x]", "^a$", "$1", "\\", "\\d",
    "-", "a-z", "a&&b", "a~b", "a#b", "[:alpha:]", "tiếng Việt", "TIẾNG VIỆT",
    "tie\u0302\u0301ng", "é", "É", "k K \u212A", "s S \u017F", "i I \u0130 \u0131", "ß ẞ",
    "١٢٣ 456 １２", "ａｂｃ_ｄ", "αβγ ΑΒΓ", "😀", "😀😀a😀", "a😀b", "𐐨𐐀", "a\u0000b",
    "\u0001\u0007\u001B", "\uFFFD", "a\uFFFDb", "  lead", "trail  ", "a1_b2-c3")

  private def view(
      name: String,
      columns: Seq[(String, DataType)],
      rows: Seq[Seq[Any]],
      nullable: Boolean = true): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType, nullable) })
    val data = rows.zipWithIndex.map { case (cells, id) =>
      val values = cells.map {
        case s: String => UTF8String.fromString(s)
        case b: Array[Byte] => UTF8String.fromBytes(b)
        case other => other
      }
      InternalRow.fromSeq(id.toLong +: values)
    }
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(data, 3), schema)
      .createOrReplaceTempView(name)
  }

  private def strings(name: String, values: Seq[Any], nullable: Boolean = true): Unit =
    view(name, Seq("s" -> StringType), values.map(Seq(_)), nullable)

  // Mẫu Java sai cú pháp.
  private val invalidPatterns: Seq[String] = Seq("(", "a)", "[", "[a-", "*a", "+", "a{",
    "a{2,1}", "\\", "(?<1>a)", "(?z)", "\\k<no>", "[z-a]", "\\p{Nope}", "x{,3}")

  override def beforeAll(): Unit = {
    super.beforeAll()
    strings("biz", business ++ lines ++ broken ++ Seq("", null))
    strings("biznn", business ++ lines ++ broken, nullable = false)
    strings("trap", tricky ++ lines ++ broken ++ Seq(null))
    strings("big", Seq(
      "abcdefg " * 5000, "0912345678," * 3000, "tiếng Việt 😀\n" * 2000,
      "x" * 20000 + "@example.com", " " * 10000, null, "a,b\r\n" * 3000))
    strings("one", Seq("abc"))
    view("cols", Seq("s" -> StringType, "p" -> StringType, "r" -> StringType,
      "n" -> IntegerType), for {
      s <- Seq[Any]("", "a1b2", "a,b", "tiếng", hx("61ff62"), null)
      p <- Seq[Any]("", "\\d", ",", "(a)(1)?", null)
      r <- Seq[Any]("", "x", null)
      n <- Seq[Any](0, 1, null)
    } yield Seq(s, p, r, n))
    invalidPatterns.zipWithIndex.foreach { case (p, i) =>
      view(s"badpat$i", Seq("s" -> StringType, "p" -> StringType), Seq(Seq("abc", p)))
    }
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql("select id, cast(s as string collate utf8_lcase) as c from one")
        .createOrReplaceTempView("coll")
    }
  }

  private def plannedWith(query: String, confs: Seq[(String, String)]): SparkPlan =
    withSQLConf((confs :+ (NativeEngineConf.ENABLED.key -> "true")): _*) {
      spark.sql(query).queryExecution.executedPlan
    }

  private def select(from: String, exprs: Seq[String]): String =
    exprs.zipWithIndex.map { case (e, i) => s"$e as r$i" }
      .mkString("select id, ", ", ", s" from $from")

  /** Gộp nhiều biểu thức vào một câu. Khi sai thì chạy từng cái để chỉ ra biểu thức lỗi. */
  private def checkGrouped(from: String, exprs: Seq[String], confs: Seq[(String, String)])(
      check: String => Unit): Unit = {
    exprs.grouped(40).foreach { group =>
      try check(select(from, group)) catch {
        case NonFatal(e) =>
          group.foreach(x => withClue(s"$x: ")(check(select(from, Seq(x)))))
          throw e
      }
    }
  }

  private def checkAllNative(from: String, exprs: Seq[String], confs: (String, String)*): Unit =
    checkGrouped(from, exprs, confs)(checkNative(_, confs: _*))

  /** Phải chạy bằng Spark, mã lý do tuỳ phần JVM xét gì trước. */
  private def checkRefused(query: String, confs: (String, String)*): Unit = {
    val reasons = Set(FallbackReason.EXPRESSION, FallbackReason.DATA_TYPE,
      FallbackReason.EVAL_MODE)
    val plan = plannedWith(query, confs)
    val reason = fallbacks(plan).map(_.reason).find(reasons.contains)
    assert(reason.isDefined, s"$query: lý do ${fallbacks(plan)}")
    checkFallback(query, reason.get, confs: _*)
  }

  /**
   * Chạy bằng Rust hay Spark đều được, kết quả phải giống. Tách nhóm trước khi gộp để một
   * mẫu bị từ chối không kéo cả câu về Spark.
   */
  private def checkEither(from: String, exprs: Seq[String], confs: (String, String)*): Unit = {
    val plans = exprs.map(e => e -> plannedWith(select(from, Seq(e)), confs))
    val (some, jvm) = plans.partition { case (_, plan) => nativePlans(plan).nonEmpty }
    // Spark có thể tách một biểu thức thành hai Project, mỗi bên chạy một cái
    val (mixed, rust) = some.partition { case (_, plan) =>
      fallbacks(plan).exists(_.reason == FallbackReason.EXPRESSION)
    }
    checkAllNative(from, rust.map(_._1), confs: _*)
    checkGrouped(from, mixed.map(_._1), confs) { query =>
      checkPartlyNative(query, FallbackReason.EXPRESSION, confs: _*)
    }
    checkGrouped(from, jvm.map(_._1), confs)(checkRefused(_, confs: _*))
  }

  /** Lỗi không thuộc hệ thống lỗi của Spark, so lớp và thông điệp của nguyên nhân gốc. */
  private def checkBothFail(query: String): Unit = {
    def attempt(engine: Boolean): (String, SparkPlan) =
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        val df = spark.sql(query)
        val error = intercept[Exception](df.collect())
        val root = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
          .take(20).toSeq.last
        (s"${root.getClass.getName}: ${root.getMessage}", df.queryExecution.executedPlan)
      }
    val (expected, _) = attempt(engine = false)
    val (actual, plan) = attempt(engine = true)
    assert(actual == expected, s"$query\n$plan")
    assert(nativePlans(plan).isEmpty, s"$query đáng lẽ phải chạy bằng Spark.\n$plan")
  }

  private def rlike(p: String): String = s"s rlike ${lit(p)}"

  private def extract(p: String, group: Int): String = s"regexp_extract(s, ${lit(p)}, $group)"

  private def replace(p: String, to: String): String =
    s"regexp_replace(s, ${lit(p)}, ${lit(to)})"

  private def item(p: String, index: Int, limit: Int = -1): String =
    s"split(s, ${lit(p)}, $limit)[$index]"

  private def tryItem(p: String, position: Int, limit: Int = -1): String =
    s"try_element_at(split(s, ${lit(p)}, $limit), $position)"

  // 1. Mẫu thường gặp trong SQL thực tế, bắt buộc chạy bằng Rust.

  private val commonMatches: Seq[String] = Seq(
    "^0\\d{9}$", "^(\\+84|84|0)[35789]\\d{8}$", "^\\d{10,11}$", "\\(\\d{3}\\) \\d{4}-\\d{4}",
    "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$", "@example\\.com$",
    "^DH-\\d{4}-\\d{6}$", "^[A-Z]{2,3}[_#-]\\d+", "^\\d{4}-\\d{2}-\\d{2}$",
    "^\\d{2}/\\d{2}/\\d{4}$", "^\\s*$", "\\s{2,}", "[^a-zA-Z0-9 ]", "^[0-9]+$", "^[A-Za-z ]+$",
    "abc|def|ghi", "(?:giao|huỷ)$", "Đơn hàng", "^.+,.+$", "\\|\\|", "^\\d+(\\.\\d+)*đ?$",
    "^\\d{1,3}(\\.\\d{1,3}){3}$", "^https?://[^/]+", "^\\d{2}[A-Z]-\\d{3}\\.\\d{2}$",
    "^\\w+$", "colou?r|ok", "[0-9]{3}$", "^[^@]+@[^@]+$")

  private val commonExtracts: Seq[(String, Int)] = Seq(
    "\\d+" -> 0, "(\\d{4})-(\\d{2})-(\\d{2})" -> 1, "(\\d{4})-(\\d{2})-(\\d{2})" -> 3,
    "@([a-zA-Z0-9.-]+)" -> 1, "^([^@]+)@" -> 1, "DH-(\\d{4})-(\\d+)" -> 2,
    "^(\\+84|84|0)(\\d+)" -> 2, "[A-Z]+" -> 0, "k1=([^;]*)" -> 1, "^https?://([^/]+)" -> 1,
    "[?&]q=([^&]*)" -> 1, "([0-9]+)([a-z]+)" -> 2, "^\\s*(\\S+)" -> 1, "số (\\d+)" -> 1,
    "a(b)?c" -> 1, "^([^,]*),([^,]*)" -> 2)

  private val commonReplaces: Seq[(String, String)] = Seq(
    "[^0-9]" -> "", "\\D+" -> "", "\\s+" -> " ", "[^a-zA-Z0-9 ]" -> "", "[.\\- ()]" -> "",
    "^(\\+84|84)" -> "0", "(\\d{4})-(\\d{2})-(\\d{2})" -> "$3/$2/$1", "[,;|]" -> " ",
    "[\\r\\n\\t]+" -> " ", "^\\s+" -> "", "(\\d{3})(\\d{3})" -> "$1 $2", "[!@#$%^&*]" -> "_",
    "[^ -~]" -> "?", "\\\\" -> "/", "\\[|\\]" -> "", "\\." -> "", "abc" -> "$0$0")

  private val commonSplits: Seq[String] = Seq(",", "\\|", ";", "\\s+", "\\s*,\\s*", "[,;|]",
    "-", "\\.", "@", "\\r?\\n", "[ \\t]+", "/", "=", "::", "\\\\")

  private val splitExprs: Seq[String] = commonSplits.flatMap { p =>
    Seq(item(p, 0), item(p, 1), item(p, 2), item(p, 1, 2), item(p, 0, 1), item(p, 3, 0),
      s"element_at(split(s, ${lit(p)}), 2)")
  }

  Seq("biz", "biznn").foreach { from =>
    test(s"RLIKE mẫu thường gặp trên $from chạy bằng Rust, ANSI và LEGACY") {
      withEachAnsiMode {
        checkAllNative(from, commonMatches.map(rlike))
      }
    }

    test(s"regexp_extract mẫu thường gặp trên $from chạy bằng Rust, ANSI và LEGACY") {
      withEachAnsiMode {
        checkAllNative(from, commonExtracts.map { case (p, g) => extract(p, g) })
      }
    }

    test(s"regexp_replace mẫu thường gặp trên $from chạy bằng Rust, ANSI và LEGACY") {
      withEachAnsiMode {
        checkAllNative(from, commonReplaces.map { case (p, r) => replace(p, r) })
      }
    }

    test(s"split lấy phần tử trên $from chạy bằng Rust, LEGACY") {
      checkAllNative(from, splitExprs, ansiOff)
    }

    test(s"try_element_at trên split của $from chạy bằng Rust, ANSI") {
      checkAllNative(from, commonSplits.flatMap(p => Seq(tryItem(p, 1), tryItem(p, 3, 3))))
    }
  }

  test("mẫu thường gặp khi tắt whole stage codegen và batch nhỏ") {
    val exprs = commonMatches.take(10).map(rlike) ++
      commonExtracts.take(8).map { case (p, g) => extract(p, g) } ++
      commonReplaces.take(8).map { case (p, r) => replace(p, r) }
    checkAllNative("biz", exprs, noWholeStage, batch(3))
    checkAllNative("biz", splitExprs.take(21), ansiOff, noWholeStage, batch(5))
  }

  test("regex trong Filter và lồng trong hàm khác chạy bằng Rust") {
    Seq(rlike("^0\\d{9}$"), s"s not rlike ${lit("\\d")}",
      s"regexp_like(s, ${lit("@")}) or s regexp ${lit("^DH")}",
      s"${extract("(\\d+)", 1)} <> ''",
      s"length(${replace("\\s+", "")}) > 5").foreach { condition =>
      checkNative(s"select id from biz where $condition", batch(7))
      checkNative(s"select id from biz where $condition", noWholeStage)
    }
    checkNative(s"select id, upper(${replace("[^a-z]", "")}) as a, " +
      s"concat(${extract("^(\\w+)", 1)}, '!') as b, " +
      s"case when ${rlike("^\\d+$")} then 'số' else s end as c from biz")
  }

  test("chuỗi dài qua RLIKE, extract, replace, split") {
    val exprs = Seq(rlike("\\d{10},"), rlike("@example\\.com$"), rlike("^\\s*$"),
      extract("\\d+", 0), extract("@([a-z.]+)", 1), replace("\\s+", " "), replace("[^a-z]", ""),
      replace(",", "|"))
    checkAllNative("big", exprs, batch(2))
    checkAllNative("big", Seq(item(",", 0), item(",", 2999), item("\\s+", 4000),
      item("\\r?\\n", 1, 2)), ansiOff, batch(3))
  }

  // 2. Mẫu bẫy, chạy ở đâu cũng được nhưng kết quả phải như Spark.

  private val trapGroups: Seq[(String, Seq[String])] = Seq(
    "dấu chấm và neo cuối" -> Seq(".", ".+", "^.*$", "^.+$", "a.c", "(?s).+", "(?d).+",
      "[^a]", "$", "^$", "abc$", "c$", "\\d+$", "\\s+$", "\\s*$", "b$|c", "(abc)$", "$a",
      "abc\\Z", "abc\\z", "\\Z", "\\z", "\\Aab", "\\Gab", "\\G.", "^abc$", "a$\\n", "[\\s\\S]$"),
    "chế độ nhiều dòng và cờ" -> Seq("(?m)^a", "(?m)a$", "(?m)^$", "(?m)^", "(?m)$",
      "(?md)a$", "(?s)a.b", "(?i)abc", "(?i)tiếng việt", "(?iu)TIẾNG VIỆT", "(?i)é", "(?i)k",
      "(?iu)k", "(?i)s", "(?iu)s", "(?i)i", "(?iu)i", "(?i)[a-z]+", "(?iu)ß", "(?i:a)b",
      "a(?i)b", "(?i)a(?-i)b", "(?x) a b # chú thích", "(?U)\\w+", "(?U)\\d+", "(?U)\\s",
      "(?U)\\b", "(?u)é"),
    "lớp viết tắt chỉ ASCII" -> Seq("\\d", "\\D", "\\w", "\\W", "\\s", "\\S", "\\b", "\\B",
      "\\bab", "ab\\b", "\\bt", "\\b\\w+\\b", "\\b.", "\\B.", "\\h", "\\H", "\\v", "\\V",
      "\\R", "\\R+", "\\X", "\\b{g}", "[\\d]+", "[^\\w]", "[^\\s]+", "[\\W\\d]", "\\s+$",
      "[\\h\\v]"),
    "thoát ký tự" -> Seq("\\Q.*\\E", "a\\Q.\\E*b", "\\Qa|b", "\\Q\\E", "[\\Q^]\\E]", "\\0101",
      "\\07", "\\x41", "\\x{1F600}", "\\x{61}+", "\\u00e9", "\\uD83D\\uDE00", "\\x00", "\\t",
      "\\n", "\\r\\n", "\\f", "\\a", "\\e", "\\cA", "\\.", "\\-", "\\/", "\\ ", "\\#", "\\&",
      "\\~", "\\\"", "\\'", "\\<", "\\>", "\\=", "\\!", "\\@", "\\%", "\\_", "\\{2\\}",
      "\\\\d", "\\^a\\$"),
    "thuộc tính Unicode" -> Seq("\\p{L}+", "\\pL", "\\P{L}+", "\\p{Lu}", "\\p{Ll}", "\\p{N}",
      "\\p{Nd}+", "\\p{P}", "\\p{S}", "\\p{M}", "\\p{Alpha}+", "\\p{Alnum}+", "\\p{Lower}",
      "\\p{Upper}", "\\p{Punct}", "\\p{Digit}", "\\p{Space}", "\\p{Cntrl}", "\\p{ASCII}+",
      "\\p{javaLowerCase}", "\\p{IsAlphabetic}+", "\\p{IsLatin}+", "\\p{InGreek}+",
      "[^\\p{L}\\p{N} ]", "(?i)\\p{Lu}", "(?i)\\p{Lower}"),
    "lớp ký tự lồng nhau và phép giao" -> Seq("[a-z&&[^b]]", "[a-d[x-z]]", "[a&&b]",
      "[a-z&&b-y]+", "[^a-z&&b]", "[^a[b]]", "[\\w&&\\D]+", "[a&b]", "[&]", "[a~~b]", "[a#b ]",
      "[[:alpha:]]", "[:alpha:]", "[+--]", "[a-]", "[-a]", "[\\d-z]", "[\\-a]", "[{}()|*+?.$^]",
      "[\\[\\]]", "x]", "a}", "[a^]", "[^^]", "[\\n-\\r]", "[^\\n]+", "[à-ỹ]+", "[^à-ỹ]+"),
    "lượng từ" -> Seq("a*", "a+?", "a*?b", "a??", "a{2}", "a{2,}", "a{1,3}?", "a*+", "a++a",
      "a?+a", "a{1,2}+a", "(?>a|ab)c", "a{0}", "x{0,0}y", "a{1000}", "a{0,100000}",
      "(a{100}){100}", "\\w{500,}", "(?:ab){2,}", "(a|b)*abb", "(a*)*b", "(a+)+c", "(a|a)*b",
      "(a?)+", "(?:)*", "(?:a|)+b", "^*a", "\\b+a", "(?:ab)+", "(?:ab)+?b", "(?:\\d+[,.])+",
      "(?:a|ab)+c", "(?:\\w+\\s)*\\w+$", "(?:a{1,2}b?){2,}", "(?:(?:a|b)+c?)+", "(?:[^,]*,)*"),
    "nhìn quanh và tham chiếu ngược" -> Seq("a(?=b)", "a(?!b)", "(?<=a)b", "(?<!a)b",
      "(a)\\1", "(?<x>a)\\k<x>", "(\\w+) \\w+ \\1", "(?<name>a+)b", "(?=a)", "(?!)"),
    "khớp rỗng" -> Seq("", "x?", "x*", "()", "(?:)", "a|", "|a", "a||b", "b*", "\\d*", "^|$",
      ",?", "\\s*", "(?m)^|$", "a{0,1}?", "😀*", "é*"),
    "ngoài BMP và Unicode" -> Seq("😀", "😀+", "[😀]", "[^😀]", "[😀-🙏]+", "^.{2}$", "^.$",
      "..", "a.b", "[𐐨𐐀]{2}", "ti.ng", "tie\u0302", "é", "[é]", "[^é]", "\uFFFD", "[^\uFFFD]+",
      "\uFFFD{2}", "Việt|VIỆT", "[αβγ]+", "١+", "ａ"))

  trapGroups.foreach { case (group, patterns) =>
    test(s"bẫy $group với RLIKE và regexp_extract") {
      checkEither("trap", patterns.map(rlike) ++ patterns.map(extract(_, 0)))
    }

    test(s"bẫy $group với regexp_replace") {
      checkEither("trap", patterns.map(replace(_, "<$0>")) ++ patterns.map(replace(_, "")))
    }

    test(s"bẫy $group với split, LEGACY") {
      val exprs = patterns.flatMap(p => Seq(item(p, 0), item(p, 1), item(p, 2, 3), item(p, 1, 0)))
      checkEither("trap", exprs, ansiOff)
    }
  }

  test("bẫy trong Filter, batch nhỏ và tắt whole stage codegen") {
    val patterns = Seq("abc$", "(?m)^a$", "\\s", "\\b", "(?i)tiếng", ".", "a*")
    checkEither("trap", patterns.map(rlike), noWholeStage, batch(1))
    checkEither("trap", patterns.map(replace(_, "-")), noWholeStage, batch(7))
    checkEither("trap", patterns.map(item(_, 1)), ansiOff, noWholeStage, batch(2))
  }

  test("nhóm bắt trong nhóm lặp, nhóm tuỳ chọn và nhánh không tham gia") {
    val cases = Seq("(a)|b" -> 1, "a|(b)" -> 1, "(a)?b" -> 1, "(a*)" -> 1, "(a*)*" -> 1,
      "(a|b)*" -> 1, "(a|b)+?c" -> 1, "((a)(b)?)+" -> 2, "((a)(b)?)+" -> 3,
      "(?:a(b)?)+" -> 1, "(?:(a)|b)+" -> 1, "(a|ab)(c|bc)?" -> 2, "(a*?)(a*)" -> 2,
      "(.*)(\\d*)" -> 2, "(.*?)(\\d+)" -> 1, "(x?)*y" -> 1, "(\\s*)(\\S*)" -> 2,
      "((((a))))" -> 4, "(?<first>\\w)(?<second>\\w)?" -> 2, "()a" -> 1, "(\\b)" -> 1,
      "(😀)(.)" -> 2, "(.)$" -> 1)
    checkEither("trap", cases.map { case (p, g) => extract(p, g) })
    checkEither("trap", cases.map { case (p, g) => replace(p, s"[$$$g]") })
  }

  test("chuỗi thay thế hợp lệ có ký tự đặc biệt") {
    val replacements = Seq("", "x", "$0", "$1", "[$1]", "$10", "$1a", "$1_", "$01", "\\$",
      "\\$1", "\\\\", "\\n", "\\a", "a\\", "é😀", "{$1}", "$1$1$1", "$2$1", " ", "#", "\n")
      .filterNot(_ == "a\\")
    val exprs = for (p <- Seq("(a)(b)?", "(\\d+)", "(.)"); r <- replacements
        if r != "$2$1" || p == "(a)(b)?") yield replace(p, r)
    checkEither("trap", exprs)
    checkEither("trap", Seq(replace("(?<grp>a)", "${grp}"), replace("x*", "-"),
      replace("", "-"), replace("(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)", "$10$1")))
  }

  Seq("$", "a$", "$$", "$x", "\\", "a\\", "$2", "${", "${none}", "$-1").foreach { to =>
    test(s"chuỗi thay thế sai $to báo lỗi như Spark, ANSI và LEGACY") {
      withEachAnsiMode {
        checkEither("one", Seq(replace("(b)", to)))
        checkEither("one", Seq(replace("không khớp", to)))
      }
    }
  }

  Seq("(a)(b)" -> 3, "(a)" -> -1, "abc" -> 1, "(?:a)" -> 1, "b" -> Int.MaxValue).foreach {
    case (p, group) =>
      test(s"regexp_extract nhóm $group ngoài phạm vi của $p báo lỗi như Spark") {
        withEachAnsiMode {
          checkRefused(s"select id, ${extract(p, group)} as r from one")
          checkRefused(s"select id, ${extract("không khớp " + p, group)} as r from one")
        }
      }
  }

  invalidPatterns.zipWithIndex.foreach { case (p, i) =>
    test(s"mẫu sai số $i $p dạng hằng và dạng cột báo lỗi như Spark") {
      // RLIKE và split ném thẳng lỗi của Java, hai hàm còn lại ném lỗi của Spark.
      checkBothFail(s"select id, ${rlike(p)} as r from one")
      checkBothFail(s"select id, s rlike p as r from badpat$i")
      checkBothFail(s"select id, try_element_at(split(s, ${lit(p)}), 1) as r from one")
      checkRefused(s"select id, ${extract(p, 0)} as r from one")
      checkRefused(s"select id, ${replace(p, "x")} as r from one")
      checkRefused(s"select id, regexp_extract(s, p, 0) as r from badpat$i")
      checkRefused(s"select id, regexp_replace(s, p, 'x') as r from badpat$i")
    }
  }

  // 3. Phần bắt buộc do Spark chạy.

  Seq("s rlike p", "regexp_like(s, p)", "regexp_extract(s, p, 0)", "regexp_replace(s, p, 'x')",
    "regexp_replace(s, 'a', r)", "regexp_replace(s, p, r)", "try_element_at(split(s, p), 1)",
    "try_element_at(split(s, ',', n), 1)", "regexp_count(s, p)").foreach { expr =>
    test(s"đối số không phải hằng $expr do Spark chạy") {
      withEachAnsiMode {
        checkRefused(s"select id, $expr as r from cols")
      }
    }
  }

  test("split lấy phần tử theo cột và split cả mảng") {
    withEachAnsiMode {
      checkNative("select id, try_element_at(split(s, ','), n + 1) as r from cols")
      checkNative("select id, split(s, ',') as r from trap")
    }
  }

  test("regexp_extract với nhóm là cột do Spark chạy") {
    checkRefused("select id, regexp_extract(s, '(a)', n) as r from cols")
  }

  test("regexp_replace có vị trí khác 1 do Spark chạy") {
    Seq(2, 3, 100).foreach { position =>
      checkRefused(s"select id, regexp_replace(s, 'a', 'x', $position) as r from trap")
    }
    checkEither("trap", Seq("regexp_replace(s, 'a', 'x', 1)"))
  }

  test("regexp_instr và regexp_extract_all chạy bằng Rust") {
    Seq("regexp_instr(s, 'a')", "regexp_extract_all(s, 'a', 0)")
      .foreach(expr => checkNative(s"select id, $expr as r from trap"))
  }

  test("collation khác nhị phân do Spark chạy") {
    Seq("c rlike 'A'", "regexp_extract(c, 'A', 0)", "regexp_replace(c, 'A', 'x')",
      "try_element_at(split(c, 'B'), 1)", "split(c, 'B')[0]",
      "regexp_count(c, 'A')", "size(regexp_extract_all(c, '(A)', 0))").foreach { expr =>
      checkFallback(s"select id, $expr as r from coll", FallbackReason.COLLATION)
    }
  }

  // 4. Các biểu thức có thể chạy ở cả hai nơi.

  private val countPatterns: Seq[String] = Seq("a", "\\d", "\\s+", "", "a*", "😀", ".", "$",
    "\\b", "(a)(b)?", ",", "(?m)^", "[^a-z]")

  test("regexp_count và regexp_substr, ANSI và LEGACY") {
    withEachAnsiMode {
      checkEither("trap", countPatterns.map(p => s"regexp_count(s, ${lit(p)})"))
      checkEither("biz", countPatterns.map(p => s"regexp_substr(s, ${lit(p)})"))
    }
  }

  test("split lấy phần tử ở ANSI và chỉ số ngoài khoảng, âm") {
    checkEither("biz", Seq(item(",", 0), tryItem(",", -1), tryItem("\\s+", -2),
      tryItem(",", 1000), tryItem(",", -1000)))
    checkEither("biz", Seq(item(",", -1), item(",", 1000), item(",", Int.MaxValue),
      s"element_at(split(s, ','), -1)", s"element_at(split(s, ','), 100)",
      tryItem(",", 1, Int.MinValue), item(",", 1, Int.MaxValue)), ansiOff)
  }

  test("split phần tử ngoài khoảng ở ANSI báo lỗi như Spark") {
    Seq("split(s, ',')[5]", "element_at(split(s, ','), 5)", "element_at(split(s, ','), 0)",
      "try_element_at(split(s, ','), 0)", "split(s, ',')[-1]").foreach { expr =>
      checkEither("one", Seq(expr))
    }
  }

  test("split với mẫu rỗng khi bật và tắt cắt bớt kiểu cũ") {
    Seq("true", "false").foreach { legacy =>
      val conf = SQLConf.LEGACY_TRUNCATE_FOR_EMPTY_REGEX_SPLIT.key -> legacy
      val exprs = for (limit <- Seq(-1, 0, 1, 2, 3, 100); i <- Seq(0, 1, 2)) yield
        item("", i, limit)
      checkEither("trap", exprs, conf, ansiOff)
    }
  }

  test("RLIKE khi bật rút gọn mẫu thành contains") {
    val patterns = Seq("abc", "abc|def", ".*ab.*", "(a|b)", "a|b|c", "ti.*")
    checkEither("trap", patterns.map(rlike),
      SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "true",
      SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2")
  }
}
