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

import org.apache.spark.sql.Row
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** from_xml, to_xml, schema_of_xml và các hàm xpath phải giống Spark. */
class XmlSuite extends NativeEngineTestBase {

  private val zoneNames = Seq("UTC", "Asia/Ho_Chi_Minh", "America/Los_Angeles")

  private val reason = FallbackReason.EXPRESSION

  // Từ Java 19 engine mới nhận ghi số thực
  private def shortestDigits: Boolean = Runtime.version().feature() >= 19

  /** Bảng (id, x), đi qua RDD để Spark không tính sẵn lúc tối ưu. */
  private def createDocs(name: String, documents: Seq[String]): Unit = {
    val rows = documents.zipWithIndex.map { case (text, id) => Row(id, text) }
    val schema = new StructType().add("id", IntegerType).add("x", StringType)
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 3), schema)
      .createOrReplaceTempView(name)
  }

  private def pick(random: Random, items: Seq[String]): String =
    items(random.nextInt(items.length))

  // Chữ đã thoát sẵn, dùng được cả trong thẻ lẫn trong thuộc tính
  private val texts = Seq("1", "-2", "2.5", " 7 ", "", "  ", "x", "é ỳ", "&amp;&lt;", "&#65;",
    "true", "2024-01-02", "1e3", "+4", "100000", "-0.0", "NA", "\n")

  /** Văn phạm nhỏ: thẻ a, b, c, thuộc tính i, j, tối đa ba lớp. */
  private def element(random: Random, name: String, depth: Int): String = {
    val attributes = Seq("i", "j").filter(_ => random.nextInt(4) == 0)
      .map(key => " " + key + "=\"" + pick(random, texts) + "\"").mkString
    val children = if (depth >= 3) 0 else random.nextInt(4)
    val body = if (children == 0) {
      pick(random, texts)
    } else {
      Seq.fill(children) {
        val gap = pick(random, Seq("", "", "\n  ", "t"))
        gap + element(random, pick(random, Seq("a", "b", "c")), depth + 1)
      }.mkString
    }
    if (body.isEmpty && random.nextBoolean()) {
      s"<$name$attributes/>"
    } else {
      s"<$name$attributes>$body</$name>"
    }
  }

  private def randomDocuments(seed: Int, count: Int): Seq[String] = {
    val random = new Random(seed)
    Seq.fill(count)(element(random, "a", 1))
  }

  /** Bản ghi đúng kiểu cho from_xml, để engine tự tính được cả batch. */
  private def typedDocuments(seed: Int, count: Int): Seq[String] = {
    val random = new Random(seed)
    val ints = Seq("1", "-2", " 7 ", "+4", "0", "2147483647", "-2147483647")
    val doubles = Seq("2.5", "-0.0", "1e3", "-7", ".5", "100.", " 1.25 ")
    val booleans = Seq("true", "FALSE", "1", "0", " True ")
    val words = Seq("x", " hai chữ ", "é", "&amp;&lt;", "")
    def one(tag: String, values: Seq[String]): String = s"<$tag>${pick(random, values)}</$tag>"
    def item(): String = random.nextInt(9) match {
      case 0 => one("a", ints)
      case 1 => one("d", doubles)
      case 2 => one("o", booleans)
      case 3 => one("s", words)
      case 4 => s"<st>${one("x", ints)}${one("y", words)}</st>"
      case 5 => one("arr", ints)
      case 6 => s"<skip><a>${pick(random, words)}</a></skip>"
      case 7 => pick(random, Seq("<a/>", "<s/>", "<st/>", "<arr/>", "<st k=\"9\"/>"))
      case _ => "\n  "
    }
    Seq.fill(count) {
      val id = if (random.nextBoolean()) " id=\"" + pick(random, ints) + "\"" else ""
      s"<r$id>${Seq.fill(random.nextInt(7))(item()).mkString}</r>"
    }
  }

  private val xpathDocuments = Seq(
    "<a><b>1</b><b>2.5</b><c>x</c></a>",
    """<a i="7"><b i="1">b1</b><b>b2</b><b i="3"/></a>""",
    "<a>  </a>",
    "<a/>",
    "<a><b><c>deep</c><c>er</c></b>tail</a>",
    "<a><b> 12 </b></a>",
    "<a><b>100000</b><b>99999999999999999999</b></a>",
    "<a><b>-0</b></a>",
    "<a><b>+1</b><b>1e3</b></a>",
    "<a>&amp;&lt;é</a>",
    "<a><b><![CDATA[7]]></b></a>",
    """<?xml version="1.0" encoding="UTF-8"?><!--c--><a><b>3</b></a>""",
    "<b><a>1</a></b>",
    "<a>\r\n<b>x\r\ny</b></a>",
    "",
    null)

  private val plainPaths = Seq("a", "/a/b", "a/b", "a/b/c", "a/d", "a/text()", "a/b/text()",
    "a/@i", "a/b/@i")

  private val totalPaths = Seq("sum(a/b)", "count(a/b)", "sum(a/b/@i)", "count(/a/b/text())")

  private def numbers(path: String): String =
    Seq("xpath_boolean", "xpath_short", "xpath_int", "xpath_long", "xpath_float", "xpath_double")
      .map(name => s"$name(x, '$path')").mkString(", ")

  private def checkXPath(table: String): Unit = {
    plainPaths.foreach { path =>
      checkNative(
        s"select id, xpath(x, '$path'), xpath_string(x, '$path'), ${numbers(path)} from $table")
    }
    totalPaths.foreach(path => checkNative(s"select id, ${numbers(path)} from $table"))
  }

  test("xpath trên đường dẫn chỉ gồm tên thẻ") {
    createDocs("docs", xpathDocuments)
    checkXPath("docs")
  }

  test("xpath từng dòng để dòng phải nhờ JVM không che dòng khác") {
    createDocs("docs", xpathDocuments)
    xpathDocuments.indices.foreach { id =>
      checkNative("select id, xpath(x, 'a/b/text()'), xpath_string(x, 'a'), " +
        s"xpath_int(x, 'a/b'), xpath_long(x, 'sum(a/b)') from docs where id = $id")
    }
  }

  test("xpath trên tài liệu sinh ngẫu nhiên") {
    createDocs("random", randomDocuments(seed = 42, count = 200))
    checkXPath("random")
  }

  test("đường dẫn xpath ngoài tập con thì chạy bằng Spark") {
    createDocs("docs", Seq("<a><b>1</b><b>2</b></a>"))
    Seq("xpath_string(x, 'a//b')", "xpath_string(x, 'a/b[2]')", "xpath(x, 'a/*')",
      "xpath_int(x, 'a/b + 1')", "xpath_string(x, 'sum(a/b)')", "xpath_boolean(x, 'a/b = 2')",
      "xpath_string(x, 'a/node()')").foreach { call =>
      checkFallback(s"select $call from docs", reason)
    }
  }

  private val records = Seq(
    "<r><a>1</a><b>-9223372036854775807</b><s> hai </s></r>",
    "<r><a>2147483647</a><b>+5</b><f>1.5</f><d>-0.0</d><m>1,234.50</m><o>TRUE</o></r>",
    "<r><a>-2147483648</a><s>x</s></r>",
    "<r><a>1.5</a><s>x</s></r>",
    "<r><dt>2024-02-29</dt><ts>2024-03-10 02:30:00</ts><n>2024-03-10 02:30:00</n></r>",
    "<r><ts>2024-11-03T01:30:00</ts><dt>1582-10-10</dt></r>",
    "<r><ts>2024-01-01T10:00:00.123+07:00</ts></r>",
    "<r><f>NaN</f><d>Infinity</d><m>1e3</m></r>",
    "<r><st><x>1</x><y/></st><arr>1</arr><arr>2</arr></r>",
    """<r><sts k="p" id="1"/><sts k="q"><k>r</k></sts></r>""",
    """<r id="9" _id="x">chữ<a>3</a></r>""",
    "<r><A>4</A><S>hoa</S></r>",
    "<r><s/><a/><st/><arr/></r>",
    "<r><s><x>lồng</x></s></r>",
    "<r><a><![CDATA[5]]></a><s><![CDATA[<c>]]></s></r>",
    """<?xml version="1.0"?><!-- c --><r><a>6</a></r>""",
    "<r><s>&amp;&lt;&gt;&apos;&quot;&#65;&#x42;</s></r>",
    "<r><s>a\r\nb\rc</s></r>",
    """<n:r xmlns:n="u"><n:a>1</n:a></n:r>""",
    "<!DOCTYPE r><r/>",
    "<r><a>1</a>",
    "<r></x>",
    "",
    "   ",
    "abc",
    "<r/><r/>",
    "<r><s> NA </s><a>NA</a></r>",
    null)

  private val recordSchema = "a int, b bigint, s string, f float, d double, m decimal(10, 2), " +
    "o boolean, dt date, ts timestamp, n timestamp_ntz, st struct<x: int, y: string>, " +
    "arr array<int>, sts array<struct<_k: string, k: string, _id: int>>, _id string, " +
    "_VALUE string, _corrupt_record string"

  test("from_xml với kiểu nguyên thuỷ, STRUCT và ARRAY") {
    createDocs("records", records)
    zoneNames.foreach { zone =>
      checkNative(s"select id, from_xml(x, '$recordSchema') from records",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone)
    }
    checkNative(s"select id, from_xml(x, '$recordSchema') from records",
      SQLConf.CASE_SENSITIVE.key -> "true")
  }

  test("from_xml từng dòng để bản ghi khó không che bản ghi thường") {
    createDocs("records", records)
    records.indices.foreach { id =>
      checkNative(s"select id, from_xml(x, '$recordSchema') from records where id = $id")
    }
  }

  test("from_xml với các tuỳ chọn đọc") {
    createDocs("records", records ++ Seq(
      """<r at_k="1"><k at_k="2">t</k></r>""", "<r><k> </k><s></s></r>"))
    val schema = "s string, a int, at_k string, k struct<at_k: int, val: string>, val string"
    Seq("'attributePrefix', 'at_', 'valueTag', 'val'", "'nullValue', 'NA'", "'nullValue', ''",
      "'ignoreSurroundingSpaces', 'false'", "'excludeAttribute', 'true'",
      "'ignoreNamespace', 'true', 'rowTag', 'r'", "'mode', 'permissive'").foreach { option =>
      checkNative(s"select id, from_xml(x, '$schema', map($option)) from records")
      Seq(0, 1, 26, 28, 29).foreach { id =>
        checkNative(s"select id, from_xml(x, '$schema', map($option)) from records where id = $id")
      }
    }
  }

  test("from_xml với cột bản ghi hỏng đặt tên khác") {
    createDocs("records", records)
    checkNative("select id, from_xml(x, 'bad string, a int', " +
      "map('columnNameOfCorruptRecord', 'bad')) from records")
    checkNative("select id, from_xml(x, 's string, hong string') from records",
      SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD.key -> "hong")
  }

  test("from_xml FAILFAST báo lỗi ở đúng dòng") {
    createDocs("rows", Seq("<r><a>1</a></r>", "<r><a>x</a></r>", "<r><a>"))
    val call = "from_xml(x, 'a int', map('mode', 'FAILFAST'))"
    checkNative(s"select id, $call from rows where id = 0")
    Seq(1, 2).foreach { id =>
      checkNativeFails(s"select $call from rows where id = $id", "MALFORMED_RECORD_IN_PARSING",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
    }
  }

  test("from_xml và schema_of_xml trên bản ghi sinh ngẫu nhiên đúng kiểu") {
    createDocs("typed", typedDocuments(seed = 7, count = 300))
    val schema = "a int, d double, o boolean, s string, st struct<x: int, y: string, _k: int>, " +
      "arr array<int>, _id int"
    checkNative(s"select id, from_xml(x, '$schema') from typed")
    checkNative(s"select id, from_xml(x, '$schema', map('nullValue', '1')) from typed")
    checkNative("select id, from_xml(x, schema_of_xml('<r id=\"1\"><a>1</a><s>x</s></r>')) " +
      "from typed")
    checkNative("select id, schema_of_xml('<p><a>1</a><b>x</b></p>') from typed")
  }

  test("from_xml trên cây thẻ sinh ngẫu nhiên, gồm cả bản ghi bị cắt cụt") {
    val documents = randomDocuments(seed = 11, count = 200)
    createDocs("random", documents)
    createDocs("broken", documents.map(text => text.dropRight(1 + text.length % 5)))
    val schema = "a string, b array<struct<c: string, _i: string>>, c int, _i string, " +
      "_VALUE string, _corrupt_record string"
    Seq("random", "broken").foreach { table =>
      checkNative(s"select id, from_xml(x, '$schema') from $table")
    }
  }

  test("phần from_xml chưa hỗ trợ thì chạy bằng Spark") {
    createDocs("records", Seq("<r><a>1</a></r>", "<r><a>2</a></r>"))
    Seq("'a map<string, int>'", "'a binary'", "'a int, xs_any string'",
      "'a int', map('timestampFormat', 'dd/MM/yyyy')", "'a int', map('locale', 'de-DE')",
      "'a date', map('dateFormat', 'dd/MM/yyyy')").foreach { arguments =>
      checkFallback(s"select from_xml(x, $arguments) from records", reason)
    }
    checkFallback("select from_xml(x, 'a date') from records", reason,
      SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "LEGACY")
  }

  private def createValues(): Unit = {
    createData("w", """select * from values
      |  (1, 1, 10L, 'x', cast(1.5 as float), -0.0D, cast('12.5' as decimal(20, 7)), true,
      |    date'2024-02-29', timestamp'2024-01-01 10:00:00.123456',
      |    timestamp_ntz'2024-03-10 02:30:00.000999'),
      |  (2, -2147483648, -9223372036854775808L, 'Tiếng "Việt"', cast('NaN' as float),
      |    cast('-Infinity' as double), cast('-0.0000001' as decimal(20, 7)), false,
      |    date'0001-01-01', timestamp'1800-01-01 00:00:00', timestamp_ntz'1969-12-31 23:59:59'),
      |  (3, null, null, null, null, null, null, null, null, null, null),
      |  (4, 0, 0L, 'a<b&c', cast(1e-7 as float), 1e22D, cast(0 as decimal(20, 7)), true,
      |    date'9999-12-31', timestamp'2024-11-03 01:30:00', timestamp_ntz'0001-01-01 00:00:00'),
      |  (5, 5, 5L, '', cast(100 as float), 4.9E-324D, cast('1' as decimal(20, 7)), null,
      |    date'1969-12-31', null, null),
      |  (6, 6, 6L, '  hai  đầu  ', cast(0.1 as float), 0.1D, null, false,
      |    null, timestamp'2024-03-10 03:00:00', null)
      |  as v(id, i, l, s, f, d, m, o, dt, ts, n)""".stripMargin)
    createData("nested", "select id, i, s, array(i, null, 7) as arr, " +
      "map('k', i, '_a', 2) as mp, named_struct('x', i, '_y', s) as st, " +
      "array(array(i), array(i, 2)) as aa, " +
      "if(id = 2, null, named_struct('i', i, 'k', id)) as maybe from w")
  }

  private def checkRows(query: String => String): Unit = {
    checkNative(query(""))
    (1 to 6).foreach(id => checkNative(query(s" where id = $id")))
  }

  test("to_xml với giá trị vô hướng") {
    createValues()
    checkRows(where => s"select id, to_xml(struct(i, l, s, o)) from w$where")
    checkRows(where => s"select id, to_xml(struct(id, m)) from w$where")
    checkRows(where =>
      s"select id, to_xml(named_struct('_id', i, '_s', s, '_VALUE', l, 'k', id)) from w$where")
    val floating = "select id, to_xml(struct(id, f, d)) from w"
    if (shortestDigits) checkNative(floating) else checkFallback(floating, reason)
  }

  test("to_xml với ngày giờ theo múi giờ của phiên") {
    createValues()
    zoneNames.foreach { zone =>
      Seq("struct(id, dt, ts, n)", "named_struct('_t', ts, '_d', dt, '_n', n, 'k', id)")
        .foreach { input =>
          checkNative(s"select id, to_xml($input) from w",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone)
        }
    }
  }

  test("to_xml với ARRAY, MAP, STRUCT lồng nhau và tuỳ chọn ghi") {
    createValues()
    checkRows(where => s"select id, to_xml(struct(id, arr, mp, st)) from nested$where")
    checkRows(where =>
      s"select id, to_xml(struct(aa, id), map('arrayElementName', 'e')) from nested$where")
    Seq("'rowTag', 'item', 'indent', ''", "'nullValue', 'NA'", "'nullValue', ''",
      "'indent', '\t'", "'attributePrefix', 'at_', 'valueTag', 'val'").foreach { option =>
      checkRows(where =>
        s"select id, to_xml(struct(id, i, s, arr), map($option)) from nested$where")
    }
    checkNative("select id, to_xml(maybe) from nested")
    checkNative("select id, from_xml(to_xml(struct(id, i, s, arr)), " +
      "'id int, i int, s string, arr array<int>') from nested")
  }

  test("phần to_xml chưa hỗ trợ thì chạy bằng Spark") {
    createValues()
    Seq("struct(cast(s as binary) as b)", "struct(id), map('timestampFormat', 'dd/MM/yyyy')",
      "struct(id), map('rowTag', 'dòng')", "struct(id), map('indent', '--')")
      .foreach(arguments => checkFallback(s"select to_xml($arguments) from w", reason))
  }
}
