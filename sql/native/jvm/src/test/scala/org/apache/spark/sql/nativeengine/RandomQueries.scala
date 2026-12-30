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

import scala.collection.mutable
import scala.util.Random
import scala.util.control.NonFatal
import scala.util.hashing.MurmurHash3

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.Exchange
import org.apache.spark.sql.internal.SQLConf

/** Kiểu SQL mà bộ sinh biết dựng. */
sealed abstract class SqlKind(val sql: String)

object SqlKind {
  case object Bool extends SqlKind("boolean")
  case object I8 extends SqlKind("tinyint")
  case object I16 extends SqlKind("smallint")
  case object I32 extends SqlKind("int")
  case object I64 extends SqlKind("bigint")
  case object F32 extends SqlKind("float")
  case object F64 extends SqlKind("double")
  case class Dec(precision: Int, scale: Int) extends SqlKind(s"decimal($precision,$scale)")
  case object Str extends SqlKind("string")
  case object Bin extends SqlKind("binary")
  case object Day extends SqlKind("date")
  case object Ts extends SqlKind("timestamp")
  case object Ntz extends SqlKind("timestamp_ntz")
  case object Ints extends SqlKind("array<int>")
  case object Strs extends SqlKind("array<string>")
  case object IntMap extends SqlKind("map<string,int>")
  case object Struct extends SqlKind("struct<a:int,b:string>")

  val Decimals: Seq[Dec] = Seq(Dec(5, 2), Dec(10, 0), Dec(18, 6), Dec(38, 18), Dec(38, 0))
}

/** Cây biểu thức dạng chữ: các đoạn chữ xen kẽ với các con, nên bỏ một nhánh chỉ là ghép lại. */
case class ExprNode(kind: SqlKind, parts: Seq[String], children: Seq[ExprNode]) {
  def sql: String =
    parts.head + children.zip(parts.tail).map { case (child, part) => child.sql + part }.mkString

  /** Các cây nhỏ hơn cùng kiểu: lấy một nhánh, thay bằng cột, hoặc thu nhỏ một nhánh con. */
  def smaller(columns: SqlKind => Seq[ExprNode]): Iterator[ExprNode] =
    if (children.isEmpty) {
      Iterator.empty
    } else {
      children.iterator.filter(_.kind == kind) ++ columns(kind).iterator ++
        children.indices.iterator.flatMap { i =>
          children(i).smaller(columns).map(child => copy(children = children.updated(i, child)))
        }
    }
}

/** Cột của bảng dữ liệu: tên, kiểu SQL và cách sinh một giá trị khác null. */
case class TableColumn(name: String, sqlType: String, value: Random => String)

/** Giá trị viết thành câu SQL, dùng cho cả dữ liệu lẫn hằng trong biểu thức. */
object RandomValues {
  import SqlKind._

  // Các mảnh để ghép chuỗi ngẫu nhiên, gồm cả ký tự nhiều byte và ký tự phải thoát
  private val Pieces = Seq("a", "B", " ", ",", "1", "-", ".", "é", "ß", "İ", "chữ", "😀", "%",
    "_", "'", "\\")

  def pick[T](random: Random, values: Seq[T]): T = values(random.nextInt(values.length))

  def quote(text: String): String =
    "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"

  private def decimal(text: String, kind: SqlKind): String = s"cast('$text' as ${kind.sql})"

  private def numbers(kind: SqlKind, values: Seq[String]): Seq[String] =
    values.map(v => s"cast('$v' as ${kind.sql})")

  /** Giá trị biên của từng kiểu. */
  def edges(kind: SqlKind): Seq[String] = kind match {
    case Bool => Seq("true", "false")
    case I8 => Seq(-128, -127, -2, -1, 0, 1, 2, 7, 100, 127).map(v => s"(${v}Y)")
    case I16 => Seq(-32768, -32767, -1, 0, 1, 3, 1000, 32767).map(v => s"(${v}S)")
    case I32 =>
      Seq(Int.MinValue, Int.MinValue + 1, -1000000, -1, 0, 1, 2, 10, Int.MaxValue)
        .map(v => s"($v)")
    case I64 =>
      Seq(Long.MinValue, Long.MinValue + 1, -1L, 0L, 1L, 1000000007L, 9007199254740993L,
        Long.MaxValue).map(v => s"(${v}L)")
    case F32 =>
      numbers(kind, Seq("0.0", "-0.0", "1.5", "-2.25", "0.1", "16777216.0", "3.4028235E38",
        "-3.4028235E38", "1.4E-45", "NaN", "Infinity", "-Infinity"))
    case F64 =>
      numbers(kind, Seq("0.0", "-0.0", "1.5", "-2.25", "0.1", "1e10", "9.007199254740993E15",
        "1.7976931348623157E308", "-1.7976931348623157E308", "4.9E-324", "NaN", "Infinity",
        "-Infinity"))
    case Dec(precision, scale) =>
      val top = "9" * (precision - scale) + (if (scale == 0) "" else "." + "9" * scale)
      val unit = new java.math.BigDecimal(java.math.BigInteger.ONE, scale).toPlainString
      Seq("0", "1", "-1", "2.5", "-2.5", unit, "-" + unit, top, "-" + top)
        .map(decimal(_, kind))
    case Str =>
      Seq("", " ", "a", "abc", "aBc Def", "  xy  ", "a,b,,c", "ß", "İ", "ǅ", "ΣΑΣ", "chữ Việt",
        "日本語", "😀x", "123", "-45.6", "1e3", "true", "2024-02-29", "1969-12-31 23:59:59.5",
        "NaN", "%_", "a\tb", "it's", "c:\\x").map(quote)
    case Bin =>
      Seq("X''", "X'00'", "X'FF'", "X'C3A9'", "X'616263'", "X'80'", "X'612C62'", "X'E1BB'")
    case Day =>
      Seq("0001-01-01", "1582-10-04", "1582-10-15", "1969-12-31", "1970-01-01", "2000-02-29",
        "2024-03-10", "2024-12-31", "9999-12-31").map(v => s"date'$v'")
    case Ts => moments.map(v => s"timestamp'$v'")
    case Ntz => moments.map(v => s"timestamp_ntz'$v'")
    case Ints =>
      Seq("cast(array() as array<int>)", "array(1, 2, 3)", "array(cast(null as int))",
        "array((-2147483648), 2147483647, 0)", "array(5, 5, null, 5)", "array(3, (-1), 2)")
    case Strs =>
      Seq("cast(array() as array<string>)", "array('a', 'b')", "array('', cast(null as string))",
        "array('ß', 'İ', 'a', 'a')")
    case IntMap =>
      Seq("cast(map() as map<string,int>)", "map('a', 1, 'b', 2)",
        "map('b', cast(null as int), 'c', (-1))", "map('a', 2147483647)")
    case Struct =>
      Seq("named_struct('a', 1, 'b', 'x')",
        "named_struct('a', cast(null as int), 'b', cast(null as string))",
        "named_struct('a', (-1), 'b', 'chữ')")
  }

  private def moments: Seq[String] = Seq("0001-01-01 00:00:00", "1582-10-15 00:00:00",
    "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "2024-03-10 01:59:59.5",
    "2024-11-03 01:30:00", "9999-12-31 23:59:59.999999")

  /** Giá trị vừa phải để ở chế độ ANSI phần lớn câu chạy xong và so được từng dòng. */
  def mild(kind: SqlKind): Seq[String] = kind match {
    case Bool => Seq("true", "false")
    case I8 => Seq("(1Y)", "(2Y)", "(3Y)", "(-2Y)", "(5Y)")
    case I16 => Seq("(1S)", "(-3S)", "(7S)", "(100S)")
    case I32 => Seq("1", "(-1)", "2", "10", "100")
    case I64 => Seq("1L", "(-5L)", "3L", "1000L")
    case F32 | F64 => numbers(kind, Seq("0.5", "1.5", "-2.25", "100.0", "3.0"))
    case Dec(_, _) => Seq("1", "-2.5", "0.5", "99.99", "3").map(decimal(_, kind))
    case Str => Seq("1", "2", "abc", "a,b", "chữ", "-3.5").map(quote)
    case Bin => Seq("X'61'", "X'616263'", "X'00'")
    case Day => Seq("date'2000-02-29'", "date'2024-03-10'", "date'1969-12-31'")
    case Ts =>
      Seq("timestamp'1969-12-31 23:59:59.999999'", "timestamp'2024-03-10 01:59:59.5'",
        "timestamp'2024-11-03 01:30:00'")
    case Ntz =>
      Seq("timestamp_ntz'1969-12-31 23:59:59.999999'", "timestamp_ntz'2024-03-10 02:30:00'")
    case Ints => Seq("array(1, 2, 3)", "array(3, 1)", "array(5, null, 5)")
    case Strs => Seq("array('a', 'b')", "array('1', 'chữ')")
    case IntMap => Seq("map('a', 1, 'b', 2)", "map('c', 3)")
    case Struct => Seq("named_struct('a', 1, 'b', 'x')", "named_struct('a', 2, 'b', 'chữ')")
  }

  private def element(random: Random): String =
    if (random.nextInt(5) == 0) "null" else s"(${random.nextInt(11) - 5})"

  private def text(random: Random): String =
    if (random.nextInt(5) == 0) "null" else randomValue(Str, random)

  // Micro giây trải từ năm 1 tới hết năm 9999
  private def micros(random: Random): Long =
    -62135596800000000L + java.lang.Math.floorMod(random.nextLong(), 315537897600000000L)

  /** Giá trị ngẫu nhiên trải khắp miền của kiểu. */
  def randomValue(kind: SqlKind, random: Random): String = kind match {
    case Bool => random.nextBoolean().toString
    case I8 => s"(${random.nextInt(256) - 128}Y)"
    case I16 => s"(${random.nextInt(65536) - 32768}S)"
    case I32 => s"(${random.nextInt() >> random.nextInt(28)})"
    case I64 => s"(${random.nextLong() >> random.nextInt(60)}L)"
    case F32 => s"cast('${java.lang.Float.intBitsToFloat(random.nextInt())}' as float)"
    case F64 => s"cast('${java.lang.Double.longBitsToDouble(random.nextLong())}' as double)"
    case Dec(precision, scale) =>
      val digits = Seq.fill(1 + random.nextInt(precision))(random.nextInt(10)).mkString
      val sign = if (random.nextBoolean()) "-" else ""
      val value = new java.math.BigDecimal(new java.math.BigInteger(digits), scale)
      decimal(sign + value.toPlainString, kind)
    case Str => quote(Seq.fill(random.nextInt(7))(pick(random, Pieces)).mkString)
    case Bin =>
      "X'" + Seq.fill(random.nextInt(5))(f"${random.nextInt(256)}%02X").mkString + "'"
    case Day => s"date_from_unix_date(${random.nextInt(3652059) - 719162})"
    case Ts => s"timestamp_micros(${micros(random)}L)"
    case Ntz => s"cast(timestamp_micros(${micros(random)}L) as timestamp_ntz)"
    case Ints => Seq.fill(random.nextInt(5))(element(random)).mkString("array(", ", ", ")")
    case Strs => Seq.fill(random.nextInt(4))(text(random)).mkString("array(", ", ", ")")
    case IntMap =>
      Seq("a", "b", "c").filter(_ => random.nextBoolean())
        .map(key => s"'$key', ${element(random)}").mkString("map(", ", ", ")")
    case Struct => s"named_struct('a', ${element(random)}, 'b', ${text(random)})"
  }

  /** Câu values dựng một bảng có cột id. Dòng đầu toàn null để cột nào cũng cho phép null. */
  def valuesQuery(random: Random, rows: Int, columns: Seq[TableColumn]): String = {
    val body = Seq.tabulate(rows) { row =>
      val cells = columns.map { column =>
        val value = if (row == 0 || random.nextInt(8) == 0) "null" else column.value(random)
        s"cast($value as ${column.sqlType})"
      }
      (row.toString +: cells).mkString("(", ", ", ")")
    }
    val names = ("id" +: columns.map(_.name)).mkString(", ")
    s"select * from values ${body.mkString(", ")} as t($names)"
  }
}

object ExpressionGenerator {
  import SqlKind._

  val Roots: Seq[SqlKind] = Seq[SqlKind](Bool, Bool, I8, I16, I32, I32, I64, I64, F32, F64, F64,
    Str, Str, Str, Bin, Day, Ts, Ntz, Ints, Strs, IntMap, Struct) ++ Decimals

  private val Likes = Seq("a%", "%b", "_%", "%chữ%", "abc", "%a%b%", "")

  private val Regexes = Seq("[0-9]+", "^a", "(?i)abc", "a|b", "\\d{2}", "[a-c]*x", "x$", "chữ")
}

/**
 * Sinh cây biểu thức đúng kiểu, sâu tối đa 4. Chỗ trống đầu của mỗi mẫu luôn chứa cột, nên Spark
 * không tính sẵn được biểu thức lúc lập kế hoạch.
 */
class ExpressionGenerator(
    random: Random,
    columns: Seq[(String, SqlKind)],
    literals: SqlKind => Seq[String]) {
  import ExpressionGenerator._
  import RandomValues.{pick, quote}
  import SqlKind._

  // Mẫu có ký hiệu a còng ở mỗi chỗ trống, kèm kiểu của từng chỗ
  private type Production = (String, Seq[SqlKind])

  def root(): ExprNode = root(pick(random, Roots))

  def root(kind: SqlKind): ExprNode = compose(kind, 3)

  private def column(kind: SqlKind): ExprNode =
    ExprNode(kind, Seq(pick(random, columns.filter(_._2 == kind).map(_._1))), Nil)

  private def expression(kind: SqlKind, depth: Int): ExprNode =
    if (depth <= 0 || random.nextInt(3) == 0) column(kind) else compose(kind, depth)

  private def argument(kind: SqlKind, depth: Int): ExprNode =
    if (random.nextInt(4) == 0) {
      ExprNode(kind, Seq(pick(random, literals(kind))), Nil)
    } else {
      expression(kind, depth)
    }

  private def compose(kind: SqlKind, depth: Int): ExprNode = {
    val options = if (random.nextInt(6) == 0) common(kind) else productions(kind)
    val (template, slots) = pick(random, options)
    val children = slots.zipWithIndex.map { case (slot, i) =>
      if (i == 0) expression(slot, depth - 1) else argument(slot, depth - 1)
    }
    ExprNode(kind, template.split("@", -1).toSeq, children)
  }

  private def of(slots: SqlKind*)(templates: String*): Seq[Production] =
    templates.map(_ -> slots)

  private def common(kind: SqlKind): Seq[Production] = {
    val branches = of(kind, kind)("coalesce(@, @)") ++
      of(Bool, kind, kind)("if(@, @, @)") ++
      of(Bool, kind, Bool, kind, kind)("case when @ then @ when @ then @ else @ end")
    if (kind == IntMap) branches else branches ++ of(kind, kind)("nullif(@, @)")
  }

  private def productions(kind: SqlKind): Seq[Production] = kind match {
    case Bool => booleans
    case I8 | I16 => integers(kind)
    case I32 => integers(kind) ++ ints
    case I64 => integers(kind) ++ longs
    case F32 => fractions(kind) ++ floats
    case F64 => fractions(kind) ++ doubles
    case target: Dec => decimals(target)
    case Str => strings
    case Bin => binaries
    case Day => dates
    case Ts => timestamps
    case Ntz => localTimestamps
    case Ints => intArrays
    case Strs => stringArrays
    case IntMap => intMaps
    case Struct => of(I32, Str)("named_struct('a', @, 'b', @)")
  }

  private def number: SqlKind =
    pick(random, Seq[SqlKind](Bool, I8, I16, I32, I64, F32, F64) ++ Decimals)

  private def hashable: SqlKind = pick(random, Roots.filter(_ != IntMap))

  private def moment: SqlKind = pick(random, Seq[SqlKind](Ts, Ntz))

  private def booleans: Seq[Production] = {
    val compared = hashable
    val operator = pick(random, Seq("=", "<=>", "<", "<=", ">", ">=", "<>"))
    val listed = pick(random, Seq[SqlKind](I32, I64, Str, Day, F64) ++ Decimals)
    val items = Seq.fill(1 + random.nextInt(3))(pick(random, literals(listed)))
    val last = if (random.nextBoolean()) s"cast(null as ${listed.sql})" else items.head
    val list = (items :+ last).mkString(", ")
    val like = quote(pick(random, Likes))
    val regex = quote(pick(random, Regexes))
    val text = pick(random, Seq[SqlKind](Str, Bin))
    of(compared, compared)(s"(@ $operator @)") ++
      of(Bool, Bool)("(@ and @)", "(@ or @)") ++
      of(Bool)("(not @)") ++
      of(compared)("(@ is null)", "(@ is not null)") ++
      of(listed)(s"(@ in ($list))", s"(@ not in ($list))") ++
      of(pick(random, Seq[SqlKind](F32, F64)))("isnan(@)") ++
      of(text, text)("contains(@, @)", "startswith(@, @)", "endswith(@, @)") ++
      of(Str)(s"(@ like $like)", s"(@ rlike $regex)", "try_cast(@ as boolean)") ++
      of(Ints, I32)("array_contains(@, @)", "exists(@, v -> v > @)") ++
      of(Strs, Str)("array_contains(@, @)") ++
      of(Ints, Ints)("arrays_overlap(@, @)") ++
      of(Ints)("forall(@, v -> v is not null)") ++
      of(number)("cast(@ as boolean)")
  }

  private def casts(kind: SqlKind): Seq[Production] = {
    val cast = s"cast(@ as ${kind.sql})"
    val tried = s"try_cast(@ as ${kind.sql})"
    of(number)(cast, tried) ++ of(Str)(cast, tried)
  }

  private def integers(kind: SqlKind): Seq[Production] =
    of(kind, kind)("(@ + @)", "(@ - @)", "(@ * @)", "(@ % @)", "pmod(@, @)", "greatest(@, @)",
      "least(@, @)", "try_add(@, @)", "try_subtract(@, @)", "try_multiply(@, @)", "(@ & @)",
      "(@ | @)", "(@ ^ @)") ++
      of(kind)("(- @)", "abs(@)", "(~ @)") ++
      casts(kind)

  private def ints: Seq[Production] = {
    val part = pick(random, Seq("year", "quarter", "month", "day", "dayofweek", "weekday",
      "dayofyear", "weekofyear"))
    val clock = pick(random, Seq("hour", "minute", "second"))
    of(Str)("length(@)", "bit_length(@)", "ascii(@)") ++
      of(Bin)("octet_length(@)") ++
      of(Str, Str)("instr(@, @)", "locate(@, @)", "levenshtein(@, @)", "find_in_set(@, @)") ++
      of(Day)(s"$part(@)", "unix_date(@)") ++
      of(moment)(s"$clock(@)") ++
      of(Day, Day)("datediff(@, @)") ++
      of(I64)("bit_count(@)") ++
      of(Ints)("size(@)", "element_at(@, 1)", "element_at(@, -1)", "array_min(@)",
        "array_max(@)") ++
      of(Strs)("size(@)") ++
      of(IntMap)("size(@)", "element_at(@, 'a')", "(@)['b']") ++
      of(Ints, I32)("(@)[@]") ++
      of(Struct)("(@).a") ++
      of(I32, I32)("shiftleft(@, @)", "shiftright(@, @)", "shiftrightunsigned(@, @)") ++
      of(hashable, hashable)("hash(@, @)")
  }

  private def longs: Seq[Production] = {
    val divided = pick(random, Seq[SqlKind](I8, I32, I64))
    of(Ints, I32)("array_position(@, @)") ++
      of(Ts)("unix_micros(@)", "unix_seconds(@)", "unix_millis(@)") ++
      of(hashable, hashable)("xxhash64(@, @)") ++
      of(I32)("factorial(@)") ++
      of(divided, divided)("(@ div @)") ++
      of(F64)("ceil(@)", "floor(@)") ++
      of(Bin)("crc32(@)") ++
      of(I64, I32)("shiftleft(@, @)", "shiftright(@, @)")
  }

  private def fractions(kind: SqlKind): Seq[Production] =
    of(kind, kind)("(@ + @)", "(@ - @)", "(@ * @)", "(@ % @)", "pmod(@, @)", "greatest(@, @)",
      "least(@, @)", "nanvl(@, @)", "try_add(@, @)") ++
      of(kind)("(- @)", "abs(@)") ++
      casts(kind)

  private def floats: Seq[Production] = of(F32)("round(@, 1)", "bround(@, -1)", "round(@, -2)")

  private def doubles: Seq[Production] = {
    val function = pick(random, Seq("sqrt", "signum", "ln", "log2", "log10", "log1p", "exp",
      "expm1", "rint", "degrees", "radians", "asin", "acos", "atan", "sinh", "cosh", "asinh",
      "acosh", "atanh"))
    val divided = pick(random, Seq[SqlKind](F64, I32, I64))
    of(F64)(s"$function(@)", "round(@, 2)", "bround(@, 0)") ++
      of(F64, F64)("pow(@, @)", "hypot(@, @)", "log(@, @)") ++
      of(divided, divided)("(@ / @)")
  }

  // Mọi mẫu trả đúng kiểu đích, nên các nhánh của coalesce, case, greatest không cần nới kiểu
  private def decimals(target: Dec): Seq[Production] = {
    val exact: SqlKind = pick(random, Decimals)
    val other: SqlKind = pick(random, Seq[SqlKind](I32, I64) ++ Decimals)
    val end = s"as ${target.sql})"
    of(exact, other)(s"cast((@ + @) $end", s"cast((@ - @) $end", s"cast((@ * @) $end",
      s"cast((@ / @) $end", s"cast((@ % @) $end", s"cast(pmod(@, @) $end",
      s"try_cast((@ * @) $end") ++
      of(target, target)("greatest(@, @)", "least(@, @)") ++
      of(target)("abs(@)", "(- @)") ++
      of(exact)(s"cast(@ $end", s"try_cast(@ $end", s"cast(ceil(@) $end",
        s"cast(floor(@) $end", s"cast(round(@, ${random.nextInt(7) - 2}) $end") ++
      of(pick(random, Seq[SqlKind](I32, I64, F64)))(s"cast(@ $end") ++
      of(Str)(s"try_cast(@ $end")
  }

  private def strings: Seq[Production] = {
    val small = random.nextInt(7) - 3
    val length = random.nextInt(6)
    val part = pick(random, Seq(1, 2, -1))
    val times = random.nextInt(4)
    val printed = pick(random, Seq[SqlKind](I8, I16, I32, I64, Bool, Bin, Day, Ts, Ntz) ++
      Decimals)
    of(Str, Str)("concat(@, @)", "concat_ws(',', @, @)", "overlay(@ placing @ from 2)") ++
      of(Str)("upper(@)", "lower(@)", "trim(@)", "ltrim(@)", "rtrim(@)", "btrim(@, 'a ')",
        s"substring(@, $small, $length)", s"left(@, $small)", s"right(@, $small)", "reverse(@)",
        "translate(@, 'abc', 'xy')", s"substring_index(@, ',', $small)", s"repeat(@, $times)",
        s"lpad(@, $length, 'ab')", s"rpad(@, $length, '*')", "initcap(@)",
        s"split_part(@, ',', $part)", "soundex(@)", "hex(@)") ++
      of(Str, Str, Str)("replace(@, @, @)") ++
      of(I64)("hex(@)", "chr(@)", "bin(@)") ++
      of(Bin)("hex(@)", "md5(@)", "sha1(@)", "sha2(@, 256)", "base64(@)") ++
      of(Str, I32)("format_string('%s|%d', @, @)") ++
      of(printed)("cast(@ as string)") ++
      of(moment)("date_format(@, 'yyyy-MM-dd HH:mm:ss.SSS')") ++
      of(Day)("monthname(@)", "dayname(@)") ++
      of(Strs)("element_at(@, 1)", "(@)[0]", "array_join(@, '|')", "array_join(@, '|', 'N')") ++
      of(Struct)("(@).b")
  }

  private def binaries: Seq[Production] = {
    val position = random.nextInt(7) - 3
    val length = random.nextInt(6)
    of(Str)("cast(@ as binary)", "unhex(@)", "try_to_binary(@, 'hex')") ++
      of(Bin, Bin)("concat(@, @)", "overlay(@ placing @ from 2)") ++
      of(Bin)(s"substring(@, $position, $length)", s"lpad(@, $length, X'00')",
        s"left(@, $position)", "unhex(hex(@))")
  }

  private def dates: Seq[Production] = {
    val unit = pick(random, Seq("YEAR", "QUARTER", "MONTH", "WEEK"))
    val weekday = pick(random, Seq("Mon", "Fri", "Sunday"))
    of(Day, I8)("date_add(@, @)", "add_months(@, @)") ++
      of(Day, I16)("date_sub(@, @)") ++
      of(Day)("last_day(@)", s"trunc(@, '$unit')", s"next_day(@, '$weekday')") ++
      of(I16, I8, I8)("make_date(@, @, @)") ++
      of(moment)("cast(@ as date)") ++
      of(Str)("try_cast(@ as date)") ++
      of(I16)("date_from_unix_date(@)")
  }

  private def timeUnit: String =
    pick(random, Seq("SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR"))

  private def timestamps: Seq[Production] = {
    val unit = timeUnit
    of(pick(random, Seq[SqlKind](Ts, Ntz, Day)))(s"date_trunc('$unit', @)") ++
      of(pick(random, Seq[SqlKind](Day, Ntz)))("cast(@ as timestamp)") ++
      of(Str)("try_cast(@ as timestamp)") ++
      of(I64)("timestamp_micros(@)", "timestamp_millis(@)") ++
      of(I32)("timestamp_seconds(@)") ++
      of(I8, Ts)(s"timestampadd($unit, @, @)")
  }

  private def localTimestamps: Seq[Production] = {
    val unit = timeUnit
    of(pick(random, Seq[SqlKind](Day, Ts)))("cast(@ as timestamp_ntz)") ++
      of(Str)("try_cast(@ as timestamp_ntz)") ++
      of(I8, Ntz)(s"timestampadd($unit, @, @)")
  }

  private def intArrays: Seq[Production] = {
    val start = 1 + random.nextInt(3)
    val count = random.nextInt(4)
    val at = pick(random, Seq(1, 2, -1))
    of(I32, I32, I32)("array(@, @, @)") ++
      of(Ints)("sort_array(@)", "sort_array(@, false)", "array_distinct(@)", "array_compact(@)",
        s"slice(@, $start, $count)", "reverse(@)", "array_sort(@)",
        "transform(@, (v, k) -> v * k)") ++
      of(Ints, Ints)("array_union(@, @)", "array_intersect(@, @)", "array_except(@, @)",
        "concat(@, @)", "flatten(array(@, @))") ++
      of(Ints, I32)("array_remove(@, @)", "transform(@, v -> v + @)", "filter(@, v -> v > @)",
        s"array_insert(@, $at, @)") ++
      of(I32)(s"array_repeat(@, $count)") ++
      of(IntMap)("map_values(@)")
  }

  private def stringArrays: Seq[Production] =
    of(Str, Str)("array(@, @)") ++
      of(Str)("split(@, ',')") ++
      of(IntMap)("map_keys(@)") ++
      of(Strs)("transform(@, v -> upper(v))", "filter(@, v -> v is not null)", "sort_array(@)",
        "array_distinct(@)", "reverse(@)", "array_compact(@)") ++
      of(Strs, Strs)("concat(@, @)")

  private def intMaps: Seq[Production] =
    of(I32, I32)("map('k', @, 'j', @)", "map_from_arrays(array('p', 'q'), array(@, @))") ++
      of(IntMap, I32)("map_filter(@, (k, v) -> v > @)", "transform_values(@, (k, v) -> v + @)",
        "map_concat(@, map('z', @))")
}

/**
 * Khung chung: so câu ở hai bên, thu nhỏ câu lệch rồi báo kèm hạt giống. Đổi hạt giống bằng thuộc
 * tính hệ thống spark.nativeEngine.test.seed.
 */
trait RandomQueries extends NativeEngineTestBase {

  protected val seed: Long =
    sys.props.get("spark.nativeEngine.test.seed").filter(_.nonEmpty).map(_.toLong).getOrElse(1L)

  /** AQE gộp partition theo số byte nên thứ tự chỉ đáng so khi câu truy vấn có ORDER BY. */
  override protected def normalize(df: DataFrame): Seq[Any] = {
    val rows = super.normalize(df)
    val shuffled = collectWithSubqueries(df.queryExecution.executedPlan) {
      case e: Exchange => e
    }.nonEmpty
    val ordered = df.queryExecution.optimizedPlan.outputOrdering.nonEmpty
    if (shuffled && !ordered) rows.sortBy(_.toString) else rows
  }

  protected val Legacy: Seq[(String, String)] = Seq(SQLConf.ANSI_ENABLED.key -> "false")

  protected val Ansi: Seq[(String, String)] = Seq(SQLConf.ANSI_ENABLED.key -> "true")

  protected val Interpreted: Seq[(String, String)] = Seq(
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
    SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString)

  private val Generated: Seq[(String, String)] = Seq(
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
    SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.FALLBACK.toString)

  /** Mỗi ca có bộ số riêng, nên chạy lại một ca không phụ thuộc các ca trước. */
  protected def randomFor(stream: Int, index: Int): Random =
    new Random(MurmurHash3.stringHash(s"$seed/$stream/$index").toLong)

  /** Số liệu và các ca lệch của một test. */
  protected class Tally {
    var queries = 0
    var native = 0
    var unusable = 0
    var diverged = 0
    val findings = mutable.ArrayBuffer.empty[String]
    val broken = mutable.ArrayBuffer.empty[String]
    val reasons = mutable.Map.empty[String, Int].withDefaultValue(0)

    // Đủ vài ca thì dừng, để một lỗi lặp lại không làm suite chạy quá lâu
    def full: Boolean = findings.size >= 5
  }

  /** Kết quả so một câu mà Spark chạy được. */
  protected case class Checked(
      native: Boolean,
      failed: Boolean,
      diverged: Boolean,
      reasons: Seq[String],
      difference: Option[String])

  private def isNative(plan: SparkPlan): Boolean = nativePlans(plan).exists {
    case native: NativeExec => native.operators.nonEmpty
    case _ => true
  }

  private def unplannable(query: String): Option[String] =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      try {
        spark.sql(query).queryExecution.executedPlan
        None
      } catch {
        case NonFatal(e) => Some(s"$query\n$e")
      }
    }

  private def attempt(query: String, engine: Boolean): Either[String, (Outcome, SparkPlan)] =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      try {
        val df = spark.sql(query)
        val outcome = outcomeOf(normalize(df))
        Right(outcome -> df.queryExecution.executedPlan)
      } catch {
        case NonFatal(e) => Left(e.toString)
      }
    }

  // Hai bên cùng lỗi thì chỉ so lớp lỗi
  private def agrees(expected: Outcome, actual: Outcome): Boolean = (expected, actual) match {
    case (Failure(left, _, _, _), Failure(right, _, _, _)) => left == right
    case _ => expected == actual
  }

  // Spark thông dịch có chỗ khác bản sinh mã, lúc đó engine phải giống bản sinh mã
  private def followsGenerated(
      query: String, confs: Seq[(String, String)], actual: Outcome): Boolean =
    confs.contains(Interpreted.head) && withSQLConf(Generated: _*) {
      attempt(query, engine = false).exists { case (outcome, _) => agrees(outcome, actual) }
    }

  private def explain(expected: Outcome, actual: Outcome): String = (expected, actual) match {
    case (Rows(left), Rows(right)) =>
      val at = left.zipAll(right, null, null).indexWhere { case (a, b) => a != b }
      s"${left.size} và ${right.size} dòng, lệch đầu tiên ở vị trí $at\n" +
        s"Spark: ${left.lift(at)}\nEngine: ${right.lift(at)}"
    case _ => s"Spark: $expected\nEngine: $actual"
  }

  private def against(
      query: String, confs: Seq[(String, String)], expected: Outcome): Checked = {
    val failed = expected.isInstanceOf[Failure]
    attempt(query, engine = true) match {
      case Left(error) =>
        val difference = Some(s"Spark: $expected\nEngine ném lỗi: $error")
        Checked(native = false, failed = failed, diverged = false, reasons = Nil,
          difference = difference)
      case Right((actual, plan)) =>
        val same = agrees(expected, actual)
        val diverged = !same && followsGenerated(query, confs, actual)
        val difference = if (same || diverged) None else Some(explain(expected, actual))
        Checked(isNative(plan), failed, diverged, fallbacks(plan).map(_.toString), difference)
    }
  }

  /** Chạy cả hai bên. Left là lý do Spark không chạy được câu này. */
  protected def examine(query: String, confs: Seq[(String, String)]): Either[String, Checked] =
    withSQLConf(confs: _*) {
      unplannable(query) match {
        case Some(error) => Left(error)
        case None =>
          attempt(query, engine = false).map { case (expected, _) =>
            against(query, confs, expected)
          }
      }
    }

  protected def differs(query: String, confs: Seq[(String, String)]): Boolean =
    examine(query, confs).exists(_.difference.nonEmpty)

  private def skip(tally: Tally, error: String): Unit = {
    tally.unusable += 1
    if (tally.broken.size < 3) tally.broken += error.take(600)
  }

  /** Chỉ lập kế hoạch: đếm câu, trả true khi Spark chạy được và engine nhận. */
  protected def admit(tally: Tally, query: String, confs: Seq[(String, String)]): Boolean =
    withSQLConf(confs: _*) {
      tally.queries += 1
      unplannable(query) match {
        case Some(error) =>
          skip(tally, error)
          false
        case None =>
          try {
            withSQLConf(NativeEngineConf.ENABLED.key -> "true") {
              val plan = spark.sql(query).queryExecution.executedPlan
              val native = isNative(plan)
              if (native) {
                tally.native += 1
              } else {
                fallbacks(plan).foreach(f => tally.reasons(f.toString) += 1)
              }
              native
            }
          } catch {
            case NonFatal(e) =>
              record(tally, query, confs, s"Engine hỏng lúc lập kế hoạch: $e")
              false
          }
      }
    }

  /** So một câu và ghi số liệu, trả true khi lệch. */
  private def judge(tally: Tally, query: String, confs: Seq[(String, String)]): Boolean = {
    tally.queries += 1
    examine(query, confs) match {
      case Left(error) =>
        skip(tally, error)
        false
      case Right(checked) =>
        if (checked.native) {
          tally.native += 1
        } else {
          checked.reasons.foreach(reason => tally.reasons(reason) += 1)
        }
        if (checked.diverged) tally.diverged += 1
        checked.difference.nonEmpty
    }
  }

  /** Bỏ dần từng phần, giữ bản nhỏ hơn khi vẫn lệch, tối đa 120 lần thử. */
  protected def shrink[T](start: T)(smaller: T => Iterator[T])(fails: T => Boolean): T = {
    var current = start
    var attempts = 120
    var reduced = true
    while (reduced) {
      val next = smaller(current).take(attempts).find { candidate =>
        attempts -= 1
        fails(candidate)
      }
      next.foreach(candidate => current = candidate)
      reduced = next.nonEmpty
    }
    current
  }

  protected def record(
      tally: Tally, query: String, confs: Seq[(String, String)], difference: String): Unit = {
    val settings = confs.map { case (key, value) => s"$key=$value" }.mkString(", ")
    tally.findings += s"hạt giống $seed, cấu hình $settings\nCâu: $query\n$difference"
  }

  protected def report(tally: Tally, query: String, confs: Seq[(String, String)]): Unit = {
    val difference = examine(query, confs).toOption.flatMap(_.difference)
    record(tally, query, confs, difference.getOrElse("Chạy lại không còn lệch"))
  }

  /** So một câu, lệch thì thu nhỏ rồi ghi vào sổ. */
  protected def compareCase[T](tally: Tally, start: T, confs: Seq[(String, String)])(
      render: T => String, smaller: T => Iterator[T]): Unit =
    if (judge(tally, render(start), confs)) {
      val smallest = shrink(start)(smaller)(candidate => differs(render(candidate), confs))
      report(tally, render(smallest), confs)
    }

  /** Không có ca lệch, bộ sinh không hỏng và phần lớn câu thật sự chạy bằng Rust. */
  protected def finish(tally: Tally): Unit = {
    val reasons = tally.reasons.toSeq.sortBy(-_._2).take(15).mkString("\n")
    info(s"hạt giống $seed: ${tally.queries} câu, ${tally.native} chạy bằng Rust, " +
      s"${tally.unusable} Spark không chạy được, ${tally.diverged} câu Spark tự khác\n$reasons")
    assert(tally.findings.isEmpty,
      s"${tally.findings.size} ca lệch, hạt giống $seed\n\n" + tally.findings.mkString("\n\n"))
    assert(tally.unusable * 5 <= tally.queries,
      s"Bộ sinh hỏng:\n${tally.broken.mkString("\n")}")
    assert(tally.native * 2 >= tally.queries - tally.unusable,
      s"Quá ít câu chạy bằng Rust:\n$reasons")
  }
}
