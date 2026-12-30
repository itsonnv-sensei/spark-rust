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
import scala.util.control.NonFatal
import scala.util.hashing.MurmurHash3

import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.execution.SparkPlan

/** Tên kiểu SQL mà bộ sinh lồng nhau biết dựng, dùng luôn làm nhãn của cây biểu thức. */
object NestedKinds {
  val I32 = "int"
  val I64 = "bigint"
  val Str = "string"
  val Bool = "boolean"
  val F64 = "double"
  val Time = "time"
  val Ym = "interval year to month"
  val Dt = "interval day to second"
  val Ints = "array<int>"
  val Strs = "array<string>"
  val Doubles = "array<double>"
  val Pair = "struct<a:int,b:string>"
  val Point = "struct<p:double,q:int>"
  val Pairs = "array<struct<x:int,y:string>>"
  val Lists = "map<string,array<int>>"
  val Deep = "struct<a:struct<b:struct<c:int,d:string>,e:array<int>>,f:decimal(10,2)>"
  val Grid = "array<array<int>>"

  // Không có MAP vì MAP không so sánh và không xếp thứ tự được
  val Orderable: Seq[String] =
    Seq(I32, Str, F64, Time, Ym, Dt, Ints, Strs, Doubles, Pair, Point, Pairs, Deep, Grid)

  val Roots: Seq[String] = Orderable ++ Seq(I64, Bool, Bool, Lists, Pairs)
}

/** Cây biểu thức dạng chữ trên kiểu lồng nhau, cách ghép và thu nhỏ giống ExprNode. */
case class NestedNode(kind: String, parts: Seq[String], children: Seq[NestedNode]) {
  def sql: String =
    parts.head + children.zip(parts.tail).map { case (child, part) => child.sql + part }.mkString

  def smaller(leaves: String => Seq[NestedNode]): Iterator[NestedNode] =
    if (children.isEmpty) {
      Iterator.empty
    } else {
      children.iterator.filter(_.kind == kind) ++ leaves(kind).iterator ++
        children.indices.iterator.flatMap { i =>
          children(i).smaller(leaves).map(child => copy(children = children.updated(i, child)))
        }
    }
}

/** Dữ liệu cho cột lồng nhau, miền giá trị nhỏ để trùng khoá khi gộp, nối và xếp. */
object NestedData {
  import NestedKinds._
  import RandomValues.{pick, quote}

  private val Words = Seq("", "a", "B", "chữ", "😀", "a:b")
  private val Reals = Seq("0.0", "-0.0", "NaN", "1.5", "-2.0", "Infinity")
  private val Clocks = Seq("00:00:00", "01:02:03.5", "23:59:59.999999", "12:00:00")

  val Directions: Seq[String] = Seq("asc", "desc", "asc nulls last", "desc nulls first")

  val JoinTypes: Seq[String] =
    Seq("join", "left join", "right join", "full join", "left semi join", "left anti join")

  private def orNull(r: Random, sqlType: String, value: => String): String =
    if (r.nextInt(7) == 0) s"cast(null as $sqlType)" else value

  private def number(r: Random): String = orNull(r, I32, s"(${r.nextInt(7) - 3})")

  private def word(r: Random): String = orNull(r, Str, quote(pick(r, Words)))

  private def real(r: Random): String = orNull(r, F64, s"cast('${pick(r, Reals)}' as double)")

  private def list(r: Random, element: Random => String): String =
    Seq.fill(r.nextInt(4))(element(r)).mkString("array(", ", ", ")")

  private def pair(r: Random): String = s"named_struct('a', ${number(r)}, 'b', ${word(r)})"

  private def point(r: Random): String = s"named_struct('p', ${real(r)}, 'q', ${number(r)})"

  private def item(r: Random): String = orNull(r, "struct<x:int,y:string>",
    s"named_struct('x', ${number(r)}, 'y', ${word(r)})")

  private def keyed(r: Random): String =
    Seq("a", "b", "c").filter(_ => r.nextBoolean())
      .map(key => s"'$key', ${list(r, number)}").mkString("map(", ", ", ")")

  private def deep(r: Random): String = {
    val core = orNull(r, "struct<c:int,d:string>",
      s"named_struct('c', ${number(r)}, 'd', ${word(r)})")
    val middle = orNull(r, "struct<b:struct<c:int,d:string>,e:array<int>>",
      s"named_struct('b', $core, 'e', ${list(r, number)})")
    s"named_struct('a', $middle, 'f', cast(${number(r)} as decimal(10,2)))"
  }

  private def grid(r: Random): String = list(r, list(_, number))

  val Columns: Seq[TableColumn] = Seq(
    TableColumn("c_b", Bool, r => r.nextBoolean().toString),
    TableColumn("c_i", I32, number),
    TableColumn("c_j", I32, number),
    TableColumn("c_l", I64, r => s"(${r.nextInt(5) - 2}L)"),
    TableColumn("c_s", Str, word),
    TableColumn("c_t2", Str, word),
    TableColumn("c_d", F64, r => quote(pick(r, Reals))),
    TableColumn("c_t", Time, r => s"TIME '${pick(r, Clocks)}'"),
    TableColumn("c_ym", Ym, r => s"make_ym_interval(${r.nextInt(3) - 1}, ${r.nextInt(12)})"),
    TableColumn("c_dt", Dt,
      r => s"make_dt_interval(${r.nextInt(3) - 1}, ${r.nextInt(3)}, 0, 1.5)"),
    TableColumn("c_ai", Ints, list(_, number)),
    TableColumn("c_bi", Ints, list(_, number)),
    TableColumn("c_as", Strs, list(_, word)),
    TableColumn("c_ad", Doubles, list(_, real)),
    TableColumn("c_st", Pair, pair),
    TableColumn("c_pt", Point, point),
    TableColumn("c_ps", Pairs, list(_, item)),
    TableColumn("c_ma", Lists, keyed),
    TableColumn("c_dp", Deep, deep),
    TableColumn("c_aa", Grid, grid))

  /** Các cột có đúng kiểu, dùng làm lá của cây biểu thức. */
  def leaves(kind: String): Seq[NestedNode] =
    Columns.filter(_.sqlType == kind).map(c => NestedNode(kind, Seq(c.name), Nil))
}

/** Sinh cây biểu thức trên kiểu lồng nhau, sâu tối đa 3, lá luôn là cột của bảng. */
class NestedGenerator(random: Random) {
  import NestedKinds._
  import RandomValues.pick

  // Mẫu có ký hiệu a còng ở mỗi chỗ trống, kèm kiểu của từng chỗ
  private type Production = (String, Seq[String])

  private val Descending = "(l, r) -> case when l < r then 1 when l > r then -1 else 0 end"

  // Null đứng cuối để hàm so vẫn nhất quán khi mảng còn null
  private val NullsLast = "(l, r) -> case when l is null and r is null then 0 " +
    "when l is null then 1 when r is null then -1 " +
    "when l < r then -1 when l > r then 1 else 0 end"

  def root(kind: String): NestedNode = compose(kind, 3)

  private def expression(kind: String, depth: Int): NestedNode =
    if (depth <= 0 || random.nextInt(3) == 0) {
      pick(random, NestedData.leaves(kind))
    } else {
      compose(kind, depth)
    }

  private def compose(kind: String, depth: Int): NestedNode = {
    val options = if (random.nextInt(6) == 0) common(kind) else productions(kind)
    val (template, slots) = pick(random, options)
    val children = slots.map(slot => expression(slot, depth - 1))
    NestedNode(kind, template.split("@", -1).toSeq, children)
  }

  private def of(slots: String*)(templates: String*): Seq[Production] =
    templates.map(_ -> slots)

  private def common(kind: String): Seq[Production] =
    of(kind, kind)("coalesce(@, @)") ++
      of(Bool, kind, kind)("if(@, @, @)", "case when @ then @ else @ end")

  private def productions(kind: String): Seq[Production] = kind match {
    case I32 => ints
    case I64 => longs
    case F64 => reals
    case Str => strings
    case Bool => booleans
    case Ints => intArrays
    case Strs => stringArrays
    case Doubles => doubleArrays
    case Point => points
    case Pair => structs
    case Pairs => structArrays
    case Lists => maps
    case Deep => deepStructs
    case Grid => grids
    case Time => times
    case Ym => yearMonths
    case Dt => dayTimes
  }

  private def ints: Seq[Production] =
    of(Ints)("size(@)", "array_min(@)", "array_max(@)",
      "aggregate(@, 0, (acc, v) -> acc + coalesce(v, 1))") ++
      of(Pairs)("size(@)", "get(@, 0).x",
        "aggregate(@, 0, (acc, s) -> acc + coalesce(s.x, 0), acc -> acc * 2)") ++
      of(Lists)("size(@)", "size(map_keys(@))") ++
      of(Grid)("size(@)") ++
      of(Pair)("(@).a") ++
      of(Point)("(@).q") ++
      of(Deep)("(@).a.b.c") ++
      of(Time)("hour(@)", "minute(@)") ++
      of(Ym)("extract(YEAR from @)", "cast(extract(MONTH from @) as int)") ++
      of(Dt)("extract(DAY from @)", "cast(extract(HOUR from @) as int)")

  // Không băm MAP vì Spark không cho
  private def longs: Seq[Production] =
    of(Ints, I32)("array_position(@, @)") ++
      of(Time, Time)("time_diff('SECOND', @, @)") ++
      of(Pair, Grid)("xxhash64(@, @)") ++
      of(Deep, Pairs)("cast(hash(@, @) as bigint)") ++
      of(Time, Ym)("xxhash64(@, @)") ++
      of(Dt, Point)("xxhash64(@, @)")

  private def reals: Seq[Production] =
    of(Point)("(@).p") ++ of(Doubles)("array_min(@)", "array_max(@)", "get(@, 0)")

  private def strings: Seq[Production] =
    of(Pair)("to_json(@)", "(@).b", "cast(@ as string)") ++
      of(Pairs)("to_json(@)", "get(@, 0).y", "array_join(transform(@, s -> s.y), '|')") ++
      of(Lists)("to_json(@)") ++
      of(Grid)("to_json(@)") ++
      of(Ints)("to_json(@)", "cast(@ as string)") ++
      of(Deep)("to_json(@)", "(@).a.b.d", "cast(@ as string)") ++
      of(Point)("to_json(@)") ++
      of(Strs)("concat_ws(',', @)", "array_join(@, '|', 'N')") ++
      of(Time)("cast(@ as string)") ++
      of(Ym)("cast(@ as string)") ++
      of(Dt)("cast(@ as string)") ++
      of(Str)("upper(@)") ++
      of(Str, Str)("concat(@, @)")

  private def booleans: Seq[Production] = {
    val compared = pick(random, Orderable)
    val operator = pick(random, Seq("=", "<=>", "<", "<=", ">", ">=", "<>"))
    of(compared, compared)(s"(@ $operator @)") ++
      of(compared, compared, compared)("(@ in (@, @))") ++
      of(compared)("(@ is null)", "(@ is not null)") ++
      of(Bool, Bool)("(@ and @)", "(@ or @)") ++
      of(Bool)("(not @)") ++
      of(Ints, I32)("exists(@, v -> v > @)") ++
      of(Pairs)("forall(@, s -> s.x is not null)") ++
      of(Pairs, Pairs)("array_contains(@, get(@, 0))") ++
      of(Ints, Ints)("arrays_overlap(@, @)") ++
      of(Lists, Str)("map_contains_key(@, @)")
  }

  private def intArrays: Seq[Production] =
    of(Ints)("transform(@, v -> v + 1)", "transform(@, (v, i) -> v * i)",
      "filter(@, (v, i) -> i % 2 = 0)", "sort_array(@)", "sort_array(@, false)",
      "array_sort(@)", "array_distinct(@)", "array_compact(@)", "slice(@, 1, 2)", "reverse(@)",
      s"array_sort(array_compact(@), $Descending)", s"array_sort(@, $NullsLast)") ++
      of(Ints, I32)("filter(@, v -> v > @)", "transform(@, v -> v + @)") ++
      of(Ints, Ints)("array_union(@, @)", "array_intersect(@, @)", "array_except(@, @)",
        "concat(@, @)", "zip_with(@, @, (a, b) -> coalesce(a, 0) + coalesce(b, 0))") ++
      of(Grid)("flatten(@)", "get(@, 0)") ++
      of(Lists)("element_at(@, 'a')", "get(map_values(@), 0)") ++
      of(Deep)("(@).a.e") ++
      of(Pairs)("transform(@, s -> s.x)")

  private def stringArrays: Seq[Production] =
    of(Pairs)("transform(@, s -> s.y)") ++
      of(Lists)("map_keys(@)") ++
      of(Strs)("sort_array(@)", "array_distinct(@)", "filter(@, v -> v is not null)",
        "reverse(@)",
        "array_sort(@, (l, r) -> length(coalesce(l, '')) - length(coalesce(r, '')))") ++
      of(Ints)("transform(@, v -> cast(v as string))") ++
      of(Strs, Strs)("concat(@, @)")

  private def doubleArrays: Seq[Production] =
    of(F64, F64)("array(@, @)") ++
      of(Doubles)("sort_array(@)", "sort_array(@, false)", "array_distinct(@)",
        "array_sort(@)") ++
      of(Doubles, Doubles)("array_union(@, @)", "array_except(@, @)", "concat(@, @)")

  private def points: Seq[Production] =
    of(F64, I32)("named_struct('p', @, 'q', @)") ++
      of(Point, Point)("greatest(@, @)", "least(@, @)") ++
      of(Point)("from_json(to_json(@), 'p double, q int')")

  private def structs: Seq[Production] =
    of(I32, Str)("named_struct('a', @, 'b', @)") ++
      of(Deep)("cast((@).a.b as struct<a:int,b:string>)") ++
      of(Pairs)("cast(get(@, 0) as struct<a:int,b:string>)") ++
      of(Pair)("from_json(to_json(@), 'a int, b string')") ++
      of(Pair, Pair)("greatest(@, @)", "least(@, @)")

  private def structArrays: Seq[Production] =
    of(Pairs, I32)("filter(@, s -> s.x > @)") ++
      of(Pairs)("transform(@, s -> named_struct('x', s.x + 1, 'y', upper(s.y)))",
        "sort_array(@)", "sort_array(@, false)", "array_sort(@)", "array_distinct(@)",
        "reverse(@)", "slice(@, 2, 2)",
        "array_sort(@, (l, r) -> coalesce(l.x, 0) - coalesce(r.x, 0))",
        s"array_sort(@, $NullsLast)",
        "from_json(to_json(@), 'array<struct<x:int,y:string>>')") ++
      of(Pairs, Pairs)("concat(@, @)", "array_union(@, @)", "array_except(@, @)") ++
      of(Ints, Strs)("cast(arrays_zip(@, @) as array<struct<x:int,y:string>>)") ++
      of(Pair, Pair)(
        "array(cast(@ as struct<x:int,y:string>), cast(@ as struct<x:int,y:string>))")

  private def maps: Seq[Production] =
    of(Pairs)("map_from_entries(transform(@, (s, i) -> " +
      "struct(concat(cast(i as string), ':', coalesce(s.y, '')), array(s.x))))") ++
      of(Ints)("map_from_entries(transform(@, (v, i) -> struct(cast(i as string), array(v))))") ++
      of(Lists)("map_filter(@, (k, v) -> size(v) > 1)",
        "transform_values(@, (k, v) -> filter(v, e -> e > 0))",
        "from_json(to_json(@), 'map<string,array<int>>')") ++
      of(Lists, Ints)("map_concat(map_filter(@, (k, v) -> k != 'z'), map('z', @))")

  private def deepStructs: Seq[Production] =
    of(Pair, Ints, I32)("named_struct('a', named_struct('b', " +
      "cast(@ as struct<c:int,d:string>), 'e', @), 'f', try_cast(@ as decimal(10,2)))") ++
      of(Deep)("from_json(to_json(@), " +
        "'a struct<b: struct<c: int, d: string>, e: array<int>>, f decimal(10,2)')") ++
      of(Deep, Deep)("greatest(@, @)")

  private def grids: Seq[Production] =
    of(Ints, Ints)("array(@, @)") ++
      of(Grid)("transform(@, v -> sort_array(v))", "filter(@, v -> size(v) > 1)",
        "sort_array(@)", "array_distinct(@)") ++
      of(Grid, Grid)("concat(@, @)")

  private def times: Seq[Production] =
    of(I32, I32)("make_time(pmod(@, 24), pmod(@, 60), 1.5)") ++
      of(Time)("time_trunc('MINUTE', @)", "cast(cast(@ as string) as time)") ++
      of(Time, Time)("greatest(@, @)", "least(@, @)")

  private def yearMonths: Seq[Production] =
    of(Ym, Ym)("(@ + @)", "(@ - @)", "greatest(@, @)") ++
      of(Ym)("(- @)", "abs(@)", "(@ * 3)") ++
      of(I32, I32)("make_ym_interval(pmod(@, 100), pmod(@, 12))")

  private def dayTimes: Seq[Production] =
    of(Dt, Dt)("(@ + @)", "(@ - @)", "least(@, @)") ++
      of(Dt)("(- @)", "abs(@)", "(@ * 2)") ++
      of(I32, I32, I32)("make_dt_interval(pmod(@, 100), pmod(@, 24), pmod(@, 60), 1.5)") ++
      of(Time, Time)("cast((@ - @) as interval day to second)")
}

/** So engine với Spark trên biểu thức, lọc, xếp, gộp, nối theo kiểu lồng nhau, INTERVAL, TIME. */
class NestedRandomSuite extends RandomQueries {
  import NestedData.{Directions, JoinTypes}
  import NestedKinds.{Bool, Orderable, Roots}
  import RandomValues.{pick, valuesQuery}

  private val Width = 4
  private val Rounds = 24

  private val Hints =
    Seq("", "/*+ broadcast(b) */ ", "/*+ merge(b) */ ", "/*+ shuffle_hash(b) */ ")

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("nest_a", valuesQuery(randomFor(0, 1), 120, NestedData.Columns), partitions = 3)
    createData("nest_b", valuesQuery(randomFor(0, 2), 60, NestedData.Columns), partitions = 2)
  }

  private def fewer[T](values: Seq[T]): Iterator[Seq[T]] =
    values.indices.iterator.filter(_ => values.size > 1).map(i => values.patch(i, Nil, 1))

  private def simpler(nodes: Seq[NestedNode]): Iterator[Seq[NestedNode]] =
    nodes.indices.iterator.flatMap { i =>
      nodes(i).smaller(NestedData.leaves).map(node => nodes.updated(i, node))
    }

  private case class ProjectionCase(expressions: Seq[NestedNode]) {
    def sql: String = {
      val columns = expressions.zipWithIndex.map { case (e, i) => s"${e.sql} as e$i" }
      s"select id, ${columns.mkString(", ")} from nest_a"
    }

    def smaller: Iterator[ProjectionCase] =
      (fewer(expressions) ++ simpler(expressions)).map(ProjectionCase(_))
  }

  private case class SortCase(keys: Seq[NestedNode], directions: Seq[String]) {
    def sql: String = {
      val columns = keys.zipWithIndex.map { case (key, i) => s"${key.sql} as k$i" }
      val order = keys.indices.map(i => s"k$i ${directions(i)}")
      s"select * from (select id, ${columns.mkString(", ")} from nest_a) " +
        s"order by ${order.mkString(", ")}, id"
    }

    def smaller: Iterator[SortCase] =
      (fewer(keys) ++ simpler(keys)).map(rest => copy(keys = rest))
  }

  private case class GroupCase(keys: Seq[NestedNode], value: NestedNode) {
    def sql: String = {
      val columns = keys.zipWithIndex.map { case (key, i) => s"${key.sql} as g$i" }
      val names = keys.indices.map(i => s"g$i").mkString(", ")
      val source = s"select id, ${columns.mkString(", ")}, ${value.sql} as v from nest_a"
      s"select $names, count(*) as n, sum(id) as t, min(v) as lo, max(v) as hi, " +
        "count(distinct v) as cd, sort_array(collect_list(id)) as ids " +
        s"from ($source) group by $names"
    }

    def smaller: Iterator[GroupCase] =
      (fewer(keys) ++ simpler(keys)).map(rest => copy(keys = rest)) ++
        value.smaller(NestedData.leaves).map(v => copy(value = v))
  }

  // Cùng một biểu thức khoá tính trên hai bảng nên có nhiều dòng khớp
  private case class JoinCase(
      hint: String, joinType: String, operator: String, keys: Seq[NestedNode]) {
    def sql: String = {
      val columns = keys.zipWithIndex.map { case (key, i) => s"${key.sql} as k$i" }
      def side(table: String): String = s"(select id, ${columns.mkString(", ")} from $table)"
      val on = keys.indices.map(i => s"a.k$i $operator b.k$i").mkString(" and ")
      val single = joinType.contains("semi") || joinType.contains("anti")
      val output = if (single) "a.id" else "a.id as x, b.id as y"
      s"select $hint$output from ${side("nest_a")} a $joinType ${side("nest_b")} b on $on"
    }

    def smaller: Iterator[JoinCase] =
      Some(copy(hint = "")).filter(_ => hint.nonEmpty).iterator ++
        (fewer(keys) ++ simpler(keys)).map(rest => copy(keys = rest))
  }

  private def modeOf(index: Int): Seq[(String, String)] = if (index % 2 == 0) Legacy else Ansi

  private def rounds(stream: Int)(body: (Tally, Random, Int) => Unit): Unit = {
    val tally = new Tally
    (0 until Rounds).iterator.takeWhile(_ => !tally.full)
      .foreach(index => body(tally, randomFor(stream, index), index))
    finish(tally)
  }

  private def projections(confs: Seq[(String, String)], stream: Int): Unit = {
    val tally = new Tally
    (0 until 14).iterator.takeWhile(_ => !tally.full).foreach { index =>
      val random = randomFor(stream, index)
      val generator = new NestedGenerator(random)
      val usable = Seq.fill(Width)(generator.root(pick(random, Roots)))
        .filter(e => admit(tally, ProjectionCase(Seq(e)).sql, confs))
      if (usable.nonEmpty) {
        compareCase(tally, ProjectionCase(usable), confs)(_.sql, _.smaller)
      }
    }
    finish(tally)
  }

  test("biểu thức lồng nhau ngẫu nhiên giống Spark ở LEGACY") {
    projections(Legacy, stream = 1)
  }

  test("biểu thức lồng nhau ngẫu nhiên giống Spark ở ANSI") {
    projections(Ansi, stream = 2)
  }

  test("điều kiện lọc trên kiểu lồng nhau giống Spark") {
    rounds(3) { (tally, random, index) =>
      val predicate = new NestedGenerator(random).root(Bool)
      def query(e: NestedNode): String = s"select id from nest_a where ${e.sql}"
      compareCase(tally, predicate, modeOf(index))(query, _.smaller(NestedData.leaves))
    }
  }

  test("ORDER BY khoá lồng nhau, INTERVAL và TIME giống Spark") {
    rounds(4) { (tally, random, index) =>
      val generator = new NestedGenerator(random)
      val keys = Seq.fill(1 + random.nextInt(2))(generator.root(pick(random, Orderable)))
      val directions = Seq.fill(keys.size)(pick(random, Directions))
      compareCase(tally, SortCase(keys, directions), modeOf(index))(_.sql, _.smaller)
    }
  }

  test("GROUP BY khoá lồng nhau, INTERVAL và TIME giống Spark") {
    rounds(5) { (tally, random, index) =>
      val generator = new NestedGenerator(random)
      val keys = Seq.fill(1 + random.nextInt(2))(generator.root(pick(random, Orderable)))
      val value = generator.root(pick(random, Orderable))
      compareCase(tally, GroupCase(keys, value), modeOf(index))(_.sql, _.smaller)
    }
  }

  test("JOIN theo khoá lồng nhau, INTERVAL và TIME giống Spark") {
    rounds(6) { (tally, random, index) =>
      val generator = new NestedGenerator(random)
      val keys = Seq.fill(1 + random.nextInt(2))(generator.root(pick(random, Orderable)))
      val join = JoinCase(pick(random, Hints), pick(random, JoinTypes),
        pick(random, Seq("=", "<=>")), keys)
      compareCase(tally, join, modeOf(index))(_.sql, _.smaller)
    }
  }
}

/** Bộ nhớ nhỏ để gộp, xếp và nối theo khoá lồng nhau trên dữ liệu lớn phải đổ đĩa. */
class NestedSpillRandomSuite extends SpillTestBase with RandomQueries {
  import NestedData.{Directions, JoinTypes}
  import RandomValues.pick

  private val Cases = 3

  private def source(rows: Int, groups: Int): String =
    s"(select id, named_struct('g', cast(id % $groups as int), " +
      s"'s', concat('khoá ', cast(id % $groups as string))) as st, " +
      s"array(cast(id % $groups as bigint), if(id % 7 = 0, null, id % 5)) as ar, " +
      "named_struct('a', array(cast(id % 13 as string), cast(null as string)), " +
      "'d', if(id % 9 = 0, cast('NaN' as double), cast(id % 3 as double))) as deep, " +
      "concat(repeat('x', 150), cast((id * 7919) % 100003 as string)) as pad " +
      s"from range(0, $rows, 1, 1))"

  /** Câu ghép từ nhiều phần, bỏ bớt phần để thu nhỏ. */
  private case class SpillCase(
      parts: Seq[String], ordered: Boolean, render: Seq[String] => String) {
    def sql: String = render(parts)

    def smaller: Iterator[SpillCase] = parts.indices.iterator
      .filter(_ => parts.size > 1)
      .map(i => copy(parts = parts.patch(i, Nil, 1)))
  }

  // Băm ngay trong từng partition để không kéo mọi dòng về driver
  private def digest(
      query: String, ordered: Boolean, engine: Boolean): (Seq[(Long, Long)], SparkPlan) =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      val df = spark.sql(query)
      val schema = df.schema
      val parts = df.queryExecution.toRdd.mapPartitions { rows =>
        val convert = CatalystTypeConverters.createToScalaConverter(schema)
        var count = 0L
        var hash = 0L
        rows.foreach { row =>
          count += 1
          val value = MurmurHash3.stringHash(convert(row).toString).toLong
          hash = if (ordered) hash * 31 + value else hash + value
        }
        Iterator((count, hash))
      }.collect().toSeq
      (parts, df.queryExecution.executedPlan)
    }

  /** Trả mô tả khi lệch, và true khi có toán tử Rust. */
  private def compareDigest(spill: SpillCase): (Option[String], Boolean) = {
    val (expected, _) = digest(spill.sql, spill.ordered, engine = false)
    try {
      val (actual, plan) = digest(spill.sql, spill.ordered, engine = true)
      val difference =
        if (actual == expected) None else Some(s"Spark: $expected\nEngine: $actual")
      (difference, nativePlans(plan).nonEmpty)
    } catch {
      case NonFatal(e) => (Some(s"Spark: $expected\nEngine ném lỗi: $e"), false)
    }
  }

  private def rounds(stream: Int)(generate: Random => SpillCase): Unit = {
    val tally = new Tally
    (0 until Cases).iterator.takeWhile(_ => !tally.full).foreach { index =>
      val start = generate(randomFor(stream, index))
      tally.queries += 1
      val (difference, native) = compareDigest(start)
      if (native) tally.native += 1
      if (difference.nonEmpty) {
        val smallest = shrink(start)(_.smaller)(s => compareDigest(s)._1.nonEmpty)
        val found = compareDigest(smallest)._1.getOrElse("Chạy lại không còn lệch")
        record(tally, smallest.sql, Nil, found)
      }
      checkNoLeftover()
    }
    finish(tally)
  }

  test("ORDER BY khoá lồng nhau đổ đĩa") {
    rounds(1) { random =>
      val keys = random.shuffle(Seq("st", "ar", "deep", "pad")).take(1 + random.nextInt(3))
        .map(key => s"$key ${pick(random, Directions)}")
      SpillCase(keys, ordered = true, render = parts =>
        s"select id, st, ar, deep, pad from ${source(200000, 100000)} " +
          s"order by ${parts.mkString(", ")}, id")
    }
  }

  test("GROUP BY khoá lồng nhau đổ đĩa") {
    rounds(2) { random =>
      val key = pick(random, Seq("st", "ar"))
      val aggregates = random.shuffle(Seq("count(*)", "sum(id)", "min(pad)", "max(pad)",
        "min(deep)", "max(ar)", "sort_array(collect_list(id))")).take(2 + random.nextInt(3))
      SpillCase(aggregates, ordered = false, render = parts => {
        val columns = parts.zipWithIndex.map { case (part, i) => s"$part as a$i" }
        s"select $key, ${columns.mkString(", ")} from ${source(200000, 100000)} group by $key"
      })
    }
  }

  test("JOIN theo khoá lồng nhau đổ đĩa") {
    rounds(3) { random =>
      val key = pick(random, Seq("st", "ar"))
      val joinType = pick(random, JoinTypes)
      val outputs = if (joinType.contains("semi") || joinType.contains("anti")) {
        Seq("a.id", "a.st", "a.ar", "a.pad")
      } else {
        Seq("a.id as x", "a.pad", "b.id as y", "b.deep")
      }
      SpillCase(outputs, ordered = false, render = parts =>
        s"select /*+ merge(b) */ ${parts.mkString(", ")} from ${source(120000, 60000)} a " +
          s"$joinType ${source(60000, 60000)} b on a.$key = b.$key")
    }
  }
}
