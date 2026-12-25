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

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, CombineFilters}
import org.apache.spark.sql.catalyst.optimizer.{PushDownPredicates, PushPredicateThroughNonJoin}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** Logic, null, so sánh và điều kiện phải giống Spark, kể cả tính ngắn mạch ở chế độ ANSI. */
class ConditionalSuite extends NativeEngineTestBase {

  // Ngày giờ lấy ra dạng java.time để không bị đổi lịch với năm cực trị.
  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.DATETIME_JAVA8API_ENABLED.key, "true")

  // Các giá trị khác null của một kiểu, viết dạng SQL.
  private case class Kind(name: String, values: Seq[String])

  private def integral(name: String, min: Long, max: Long): Kind = {
    val values = Seq(min, min + 1, -100L, -2L, -1L, 0L, 1L, 2L, 3L, 10L, 100L, max - 1, max)
    Kind(name, values.map(v => s"cast('$v' as $name)"))
  }

  private def typed(name: String, texts: Seq[String]): Seq[String] =
    texts.map(v => s"cast('$v' as $name)")

  private def micros(v: Long): String = s"timestamp_micros(cast('$v' as bigint))"

  private val kinds: Seq[Kind] = Seq(
    integral("tinyint", Byte.MinValue, Byte.MaxValue),
    integral("smallint", Short.MinValue, Short.MaxValue),
    integral("int", Int.MinValue, Int.MaxValue),
    integral("bigint", Long.MinValue, Long.MaxValue),
    Kind("date",
      s"date_from_unix_date(cast('${Int.MinValue}' as int))" +:
        typed("date", Seq("0001-01-01", "1582-10-04", "1582-10-15", "1969-12-31",
          "1970-01-01", "1970-01-02", "2000-02-29", "2024-12-31", "9999-12-31",
          "+10000-01-01")) :+
        s"date_from_unix_date(${Int.MaxValue})"),
    Kind("timestamp",
      Seq(micros(Long.MinValue), micros(-1), micros(0), micros(1), micros(999999)) ++
        typed("timestamp", Seq("0001-01-01 00:00:00", "1582-10-10 12:00:00",
          "1900-01-01 00:00:00", "2024-03-10 02:30:00", "2024-11-03 01:30:00",
          "9999-12-31 23:59:59.999999")) :+
        micros(Long.MaxValue)),
    Kind("timestamp_ntz", typed("timestamp_ntz", Seq(
      "-290308-12-21 19:59:06", "0001-01-01 00:00:00", "1582-10-10 12:00:00",
      "1900-01-01 00:00:00", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00",
      "1970-01-01 00:00:00.000001", "2024-03-10 02:30:00", "2024-11-03 01:30:00",
      "9999-12-31 23:59:59.999999", "+10000-01-01 00:00:00",
      "+294247-01-10 04:00:54.775807"))),
    Kind("string",
      Seq("''", "'a'", "'ab'", "'abc'", "'b'", "'A'", "'é'") ++
        // Byte 0, byte trên 0x7f và chuỗi không hợp lệ UTF-8.
        Seq("00", "6100", "7f", "80", "c3", "c328", "ff", "61ff")
          .map(hex => s"cast(X'$hex' as string)")),
    Kind("binary",
      Seq("", "00", "0000", "01", "61", "6162", "616263", "7f", "80", "ff", "ff00", "ffff",
        "61ff").map(hex => s"X'$hex'")))

  private val comparisons = Seq("=", "<=>", "<>", "<", "<=", ">", ">=")

  private def suffix(notNull: Boolean): String = if (notNull) "_nn" else ""

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def wholeStage(enabled: Boolean): (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enabled.toString

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  /** Lấy dòng dạng trong của Spark để giữ đúng từng byte và đúng giá trị cực trị. */
  private def source(query: String): (Seq[InternalRow], StructType) =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val df = spark.sql(query)
      (df.queryExecution.toRdd.map(_.copy()).collect().toSeq, df.schema)
    }

  private def view(
      name: String, rows: Seq[InternalRow], schema: StructType, partitions: Int): Unit =
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(rows, partitions), schema)
      .createOrReplaceTempView(name)

  private def nullability(schema: StructType, notNull: Set[String]): StructType =
    StructType(schema.map(f => f.copy(nullable = !notNull(f.name))))

  private def rowView(
      name: String, columns: Seq[(String, DataType)], rows: Seq[Seq[Any]],
      notNull: Boolean = false, partitions: Int = 1): Unit = {
    val struct = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType, !notNull) })
    val data = rows.zipWithIndex.map { case (cells, id) => Row.fromSeq(id.toLong +: cells) }
    spark.createDataFrame(spark.sparkContext.parallelize(data, partitions), struct)
      .createOrReplaceTempView(name)
  }

  // Mỗi kiểu có view một cột vals và view mọi cặp giá trị pairs kèm cột điều kiện c.
  private def registerKind(kind: Kind): Unit = {
    val all = kind.values :+ s"cast(null as ${kind.name})"
    val inline = all.zipWithIndex.map { case (v, i) => s"($i, $v)" }.mkString(", ")
    val cte = s"with v as (select * from values $inline as t(i, v)) "
    val (vals, valsSchema) =
      source(cte + "select cast(i as bigint) as id, v as a from v order by i")
    val (pairs, pairsSchema) = source(cte +
      s"select cast(x.i * ${all.size} + y.i as bigint) as id, x.v as a, y.v as b, " +
      "case (x.i + y.i) % 3 when 0 then true when 1 then false end as c " +
      "from v as x cross join v as y order by id")
    Seq(false, true).foreach { notNull =>
      val required = if (notNull) Set("id", "a", "b") else Set("id")
      val keptVals = vals.filter(r => !notNull || !r.isNullAt(1))
      val keptPairs = pairs.filter(r => !notNull || (!r.isNullAt(1) && !r.isNullAt(2)))
      view(s"vals_${kind.name}${suffix(notNull)}", keptVals,
        nullability(valsSchema, required), 2)
      view(s"pairs_${kind.name}${suffix(notNull)}", keptPairs,
        nullability(pairsSchema, required), 3)
    }
  }

  private def registerBooleans(): Unit = {
    val columns = Seq("a" -> BooleanType, "b" -> BooleanType)
    Seq(false, true).foreach { notNull =>
      val domain: Seq[Any] = if (notNull) Seq(true, false) else Seq(true, false, null)
      val rows = for (x <- domain; y <- domain) yield Seq(x, y)
      rowView(s"bools${suffix(notNull)}", columns, rows, notNull, 2)
    }
  }

  // Một cột mỗi kiểu, null xen kẽ để mỗi cột có mẫu null khác nhau.
  private val everyColumns: Seq[(String, String)] = Seq(
    "bo" -> "true", "i8" -> "cast(1 as tinyint)", "i16" -> "cast(2 as smallint)", "i32" -> "3",
    "i64" -> "4L", "f" -> "cast('NaN' as float)", "d" -> "cast('-0.0' as double)", "s" -> "''",
    "bin" -> "X''", "dt" -> "date'2024-01-01'", "ts" -> "timestamp'2024-01-01 00:00:00'",
    "ntz" -> "timestamp_ntz'2024-01-01 00:00:00'")

  private def registerEvery(): Unit = {
    val rows = (0 until 8).map { r =>
      val cells = everyColumns.zipWithIndex.map { case ((_, value), j) =>
        val isNull = r == 0 || (r > 1 && (r + j) % 3 == 0)
        if (isNull) s"if(false, $value, null)" else value
      }
      s"(${r}L, ${cells.mkString(", ")})"
    }
    val names = everyColumns.map(_._1).mkString(", ")
    val (data, schema) =
      source(s"select * from values ${rows.mkString(", ")} as t(id, $names)")
    view("every", data, nullability(schema, Set("id")), 2)
    val (solid, _) = source(s"select * from values (1L, ${everyColumns.map(_._2).mkString(", ")})")
    view("every_nn", solid, nullability(schema, schema.fieldNames.toSet), 1)
  }

  // Bảng cho tính ngắn mạch: b = 0 xen kẽ dòng cần và không cần phép chia, một partition.
  private val shortRows: Seq[Seq[Any]] = (0 until 18).map { i =>
    val p: Any = Seq[Any](true, false, null)(i % 3)
    val b: Any = Seq[Any](0, 2, null)((i / 3) % 3)
    val x: Any = if (i % 2 == 0) null else 5
    Seq(p, 10 + i, b, x)
  }

  private val zeroIds: Seq[Int] = shortRows.indices.filter(shortRows(_)(2) == 0)

  private val badRows: Seq[(String, Map[Int, Int])] = Seq(
    "first_a" -> Map(300 -> 2, 500 -> 1, 700 -> 3),
    "first_b" -> Map(300 -> 3, 301 -> 2, 302 -> 1),
    "first_c" -> Map(6 -> 4, 7 -> 1, 900 -> 2))

  private def registerFirstError(): Unit = {
    val columns = Seq("k", "a", "b", "c").map(_ -> IntegerType)
    badRows.foreach { case (name, bad) =>
      val rows = (0 until 1000).map { id =>
        bad.get(id).map(k => Seq(k, Int.MinValue, 0, -1)).getOrElse(Seq(0, 1, 1, 1))
      }
      rowView(name, columns, rows)
    }
  }

  private def registerFallback(): Unit = {
    def decimal(v: String): Any = Option(v).map(BigDecimal(_).bigDecimal).orNull
    val decimals = Seq[(String, String)](
      ("1.50", "1.50"), ("-7.25", "0.12"), (null, "1.00"), ("3.00", null), (null, null))
    rowView("decimals", Seq("x" -> DecimalType(10, 2), "y" -> DecimalType(10, 2)),
      decimals.map { case (x, y) => Seq(decimal(x), decimal(y)) })
    val strings = "values (1L, 'a', 'A'), (2L, 'b', 'c'), (3L, null, 'a') as t(id, a, b)"
    val (collated, collatedSchema) = source(
      "select id, cast(a as string collate utf8_lcase) as s, " +
        s"cast(b as string collate utf8_lcase) as t from $strings")
    view("collated", collated, collatedSchema, 2)
    val (nested, nestedSchema) = source(
      "select id, array(a, 'x') as c, array(b, 'x') as d, " +
        s"struct(a as v) as e, struct(b as v) as f from $strings")
    view("nested", nested, nestedSchema, 2)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    kinds.foreach(registerKind)
    registerBooleans()
    registerEvery()
    registerFirstError()
    registerFallback()
    rowView("sc", Seq("p" -> BooleanType, "a" -> IntegerType, "b" -> IntegerType,
      "x" -> IntegerType), shortRows)
    val chain = (0 until 40).map { i =>
      val a: Any = if (i % 11 == 7) null else i % 23 - 5
      val b: Any = if (i % 13 == 5) null else if (i == 17) 0 else i % 7 + 1
      Seq(a, b)
    }
    rowView("chain", Seq("a" -> IntegerType, "b" -> IntegerType), chain)
    assert(!spark.table("pairs_string_nn").schema("a").nullable)
    assert(!spark.table("bools_nn").schema("a").nullable)
  }

  // 1. Bảng chân trị của boolean.

  private val booleanExprs: Seq[String] = Seq("a and b", "a or b", "not a", "not b") ++
    comparisons.map(op => s"a $op b") ++
    Seq("not (a and b)", "not (a or b)", "not (a <=> b)", "a and not b", "not a or b")

  for (notNull <- Seq(false, true)) {
    val table = s"bools${suffix(notNull)}"

    test(s"bảng chân trị trong Project trên $table, ANSI và LEGACY") {
      val columns = booleanExprs.zipWithIndex.map { case (e, i) => s"$e as r$i" }.mkString(", ")
      withEachAnsiMode {
        checkNative(s"select id, $columns from $table")
      }
      checkNative(s"select id, $columns from $table", wholeStage(false))
      checkNative(s"select id, $columns from $table", batch(1))
    }
  }

  test("bảng chân trị trong Filter trên bools") {
    booleanExprs.foreach(e => checkNative(s"select id from bools where $e"))
    checkNative("select id from bools_nn where a < b or a and b", wholeStage(false))
  }

  // 2. So sánh trên các kiểu còn lại.

  private def compareColumns(left: String, right: String): String =
    comparisons.zipWithIndex.map { case (op, i) => s"$left $op $right as r$i" }.mkString(", ")

  for ((kind, index) <- kinds.zipWithIndex) {
    test(s"so sánh hai cột ${kind.name}, mọi cặp giá trị biên và null") {
      Seq(false, true).foreach { notNull =>
        checkNative(
          s"select id, ${compareColumns("a", "b")} from pairs_${kind.name}${suffix(notNull)}")
      }
      // Kiểu string lọc đủ mọi phép, kiểu khác lọc hai phép.
      val ops = if (kind.name == "string") comparisons else Seq("<", "<=>")
      ops.foreach(op => checkNative(s"select id from pairs_${kind.name} where a $op b"))
    }

    test(s"so sánh cột ${kind.name} với hằng nhỏ nhất, lớn nhất") {
      val low = kind.values.head
      val high = kind.values.last
      val columns = Seq("a" -> low, high -> "a", "a" -> high).zipWithIndex.map {
        case ((l, r), i) => comparisons.zipWithIndex
          .map { case (op, j) => s"$l $op $r as r${i}_$j" }.mkString(", ")
      }.mkString(", ")
      checkNative(s"select id, $columns from vals_${kind.name}")
    }

    test(s"so sánh ${kind.name} khi tắt wholeStage hoặc batch nhỏ") {
      val conf = if (index % 2 == 0) wholeStage(false) else batch(3)
      checkNative(s"select id, ${compareColumns("a", "b")} from pairs_${kind.name}", conf)
    }
  }

  // 3. IN và InSet.

  for (kind <- kinds) {
    val short = Seq(kind.values.head, kind.values.last)
    // Hơn 10 phần tử nên thành InSet, chừa lại giá trị đầu và cuối để có dòng không khớp.
    val long = kind.values.drop(1).take(11)
    val nothing = s"cast(null as ${kind.name})"
    val lists = Seq(short, short :+ nothing, long, long :+ nothing)
      .map(_.mkString("(", ", ", ")"))

    test(s"IN, NOT IN và InSet trên ${kind.name}, có và không có null") {
      assert(long.distinct.size > 10)
      val columns = lists.zipWithIndex.map { case (list, i) =>
        s"a in $list as r$i, a not in $list as n$i"
      }.mkString(", ")
      Seq(false, true).foreach { notNull =>
        checkNative(s"select id, $columns from vals_${kind.name}${suffix(notNull)}")
      }
      val table = s"vals_${kind.name}"
      checkNative(s"select id from $table where a in ${lists(1)}")
      checkNative(s"select id from $table where a in ${lists(3)}", wholeStage(false))
      checkNative(s"select id from $table where a not in ${lists(2)}")
    }

    test(s"IN có phần tử không phải hằng số trên ${kind.name} quay về Spark") {
      checkFallback(s"select id, a in (b, ${short.head}) as r from pairs_${kind.name}",
        FallbackReason.EXPRESSION)
    }
  }

  test("IN có phần tử không phải hằng số trong Filter quay về Spark") {
    checkFallback("select * from pairs_int where a in (b, 1)", FallbackReason.EXPRESSION)
    checkFallback("select * from pairs_string where a not in (b, 'a')", FallbackReason.EXPRESSION)
  }

  // 4. IS NULL và IS NOT NULL. Trường hợp biểu thức có thể lỗi nằm ở mục 6.

  test("IS NULL và IS NOT NULL trên mọi kiểu trong Project, cột null và NOT NULL") {
    val columns = everyColumns.map { case (c, _) =>
      s"$c is null as ${c}_null, $c is not null as ${c}_set"
    }.mkString(", ")
    Seq("every", "every_nn").foreach { table =>
      checkNative(s"select id, $columns from $table")
      checkNative(s"select id, $columns from $table", wholeStage(false))
    }
  }

  everyColumns.foreach { case (column, _) =>
    test(s"IS NULL và IS NOT NULL trên cột $column trong Filter") {
      checkNative(s"select id from every where $column is null")
      checkNative(s"select id from every where $column is not null", batch(3))
    }
  }

  // 5. COALESCE, IF, CASE và các hàm viết lại thành chúng.

  private def conditionals(kind: Kind): Seq[String] = {
    val x = kind.values(1)
    val y = kind.values.last
    val nothing = s"cast(null as ${kind.name})"
    Seq("coalesce(a, b)", s"coalesce(a, b, $x)", s"coalesce($nothing, a, $y)",
      "if(a < b, a, b)", s"if(a = b, $nothing, a)", "if(c, a, b)",
      "case when c then a end",
      s"case when c then a when a < b then b else $x end",
      s"case when $nothing = a then b when c then $y end",
      s"case a when b then a else $x end",
      s"case a when $x then b when $y then $x end",
      "nullif(a, b)", s"nullif(a, $x)", "nvl(a, b)", s"nvl2(a, b, $y)", "ifnull(b, a)")
  }

  for (kind <- kinds) {
    test(s"COALESCE, IF, CASE, nullif, nvl trên ${kind.name}") {
      val columns =
        conditionals(kind).zipWithIndex.map { case (e, i) => s"$e as r$i" }.mkString(", ")
      Seq(false, true).foreach { notNull =>
        checkNative(s"select id, $columns from pairs_${kind.name}${suffix(notNull)}")
      }
      checkNative(s"select id, $columns from pairs_${kind.name}", wholeStage(false), batch(7))
      checkNative(s"select id from pairs_${kind.name} " +
        s"where case when c then a < b else coalesce(a, b) = ${kind.values(1)} end")
    }
  }

  // 6. Tính ngắn mạch ở ANSI.

  private val longList = (1 to 11).mkString(", ")

  private val projectPositions: Seq[String] = Seq(
    "p and a div b > 0",
    "not p and a div b > 0",
    "x > 0 and a div b > 0",
    "p or a div b > 0",
    "x > 100 or a div b > 0",
    "case when p then a div b else -1 end",
    "case when p then 1 when a div b > 0 then 2 else 3 end",
    "case when p then 1 when x is null then a div b else 3 end",
    "case when p then 1 else a div b end",
    "case when p then a div b end",
    "case x when 5 then a div b else 0 end",
    "case x when a div b then 1 else 0 end",
    "case a div b when 6 then 1 when 8 then 2 else 0 end",
    "if(p, a div b, x)",
    "if(p, x, a div b)",
    "if(a div b > 0, 1, 2)",
    "coalesce(x, a div b)",
    "coalesce(x, a div b, 7)",
    "coalesce(if(p, x, null), x, a div b)",
    "nvl2(x, a div b, 0)",
    "nvl2(x, 0, a div b)",
    "nullif(x, a div b)",
    "x = a div b",
    "x < a div b",
    "cast(x as bigint) <=> (a div b)",
    "(a div b) <=> cast(x as bigint)",
    "(a div b) in (1, 2, 3)",
    s"(a div b) in ($longList)",
    "p and (a div b) in (1, null)",
    "(a div b) is null",
    "p or (a % b) is not null",
    "if(p, (a / b) is null, false)")

  private val filterPositions: Seq[String] = Seq(
    "p and a div b > 0",
    "a div b > 0 and p",
    "p or a div b > 0",
    "x > 100 or a div b > 0",
    "x is not null and a div b > 0",
    "not (p and a div b > 0)",
    "(p or x is null) and (a div b > 0 or p)",
    "case when p then a div b > 0 else x is null end",
    "coalesce(x, a div b) > 0",
    "x = a div b",
    s"p or (a div b) in ($longList)",
    "(a div b) is null",
    "(a % b) is not null")

  private def sparkFails(query: String, confs: Seq[(String, String)]): Boolean =
    withSQLConf((confs :+ (NativeEngineConf.ENABLED.key -> "false")): _*) {
      outcomeOf(spark.sql(query).collect().toSeq).isInstanceOf[Failure]
    }

  /** Spark quyết định dòng nào lỗi, rồi so riêng các dòng không lỗi và các dòng lỗi. */
  private def checkShortCircuit(expr: String, isFilter: Boolean): Unit = {
    def query(guard: Option[String]): String = if (isFilter) {
      s"select id from sc where ${guard.fold("")(g => s"$g and ")}($expr)"
    } else {
      s"select id, $expr as r from sc${guard.fold("")(g => s" where $g")}"
    }
    val strict = ansi(true)
    val failing = zeroIds.filter(id => sparkFails(query(Some(s"id = $id")), Seq(strict)))
    assert(failing.nonEmpty, s"Không dòng nào lỗi nên không thử được gì: $expr")
    val good = query(Some(s"id not in (${failing.mkString(", ")})"))
    checkNative(good, strict)
    checkNative(query(None), strict)
    if (failing.size > 1) {
      checkNative(query(Some(s"id = ${failing.last}")), strict)
    }
  }

  projectPositions.foreach { expr =>
    test(s"ngắn mạch trong Project: $expr, ANSI") {
      checkShortCircuit(expr, isFilter = false)
    }
  }

  filterPositions.foreach { expr =>
    test(s"ngắn mạch trong Filter: $expr, ANSI") {
      checkShortCircuit(expr, isFilter = true)
    }
  }

  test("ngắn mạch khi tắt wholeStage hoặc batch nhỏ, ANSI") {
    projectPositions.zipWithIndex.filter(_._2 % 3 == 0).foreach { case (expr, i) =>
      val conf = if (i % 2 == 0) wholeStage(false) else batch(2)
      checkNative(s"select id, $expr as r from sc", ansi(true), conf)
    }
    filterPositions.zipWithIndex.filter(_._2 % 2 == 0).foreach { case (expr, i) =>
      val conf = if (i % 4 == 0) wholeStage(false) else batch(2)
      checkNative(s"select id from sc where $expr", ansi(true), conf)
    }
  }

  test("mọi vị trí ngắn mạch ở LEGACY không lỗi") {
    val columns = projectPositions.zipWithIndex.map { case (e, i) => s"$e as r$i" }
    checkNative(s"select id, ${columns.mkString(", ")} from sc", ansi(false))
    filterPositions.take(4).foreach(e => checkNative(s"select id from sc where $e", ansi(false)))
  }

  // 7. Ghép nhiều tầng.

  private val manyBranches: String = (0 until 100)
    .map(i => s"when a = ${i - 50} then ${if (i % 10 == 3) "a div b" else s"b + $i"}")
    .mkString("case ", " ", " else -1 end")

  private val deepCase: String = (1 to 5).foldLeft("a div b") { (inner, i) =>
    s"case when a > $i then $inner when b is null then $i else coalesce(b, a) end"
  }

  private val composed: Seq[String] = Seq(
    "a > 0 and coalesce(case when b > 2 then a > b when b <> 0 then a div b > 0 end, b = 0)",
    "coalesce(case when b = 0 then null else a % b = 0 end, a > 3, false) or b is null",
    manyBranches,
    deepCase)

  composed.zipWithIndex.foreach { case (expr, i) =>
    test(s"biểu thức ghép nhiều tầng số $i, ANSI và LEGACY") {
      withEachAnsiMode {
        checkNative(s"select id, $expr as r from chain")
        checkNative(s"select id, $expr as r from chain", wholeStage(false), batch(7))
      }
    }
  }

  // 8. Điều kiện lọc dài.

  private def part(i: Int): String = i % 4 match {
    case 0 => s"a + $i <> b"
    case 1 => s"a - $i < b + ${i % 9}"
    case 2 => s"(a is null or a + $i > ${i % 5})"
    case _ => s"b + $i <> a"
  }

  for (size <- Seq(60, 150, 500)) {
    test(s"điều kiện lọc $size phần AND, OR và NOT") {
      val parts = (0 until size).map(part)
      val all = parts.mkString(" and ")
      val any = parts.mkString(" or ")
      val pairs = parts.grouped(2).map(_.mkString("(", " or ", ")")).mkString(" and ")
      val groups = parts.grouped(3).map(_.mkString("(", " and ", ")")).mkString(" or ")
      withEachAnsiMode {
        checkNative(s"select id from chain where $all")
      }
      Seq(pairs, groups, s"not ($all)", s"not ($any)").foreach { condition =>
        checkNative(s"select id from chain where $condition")
      }
    }

    test(s"phép chia nằm giữa chuỗi $size phần AND, ANSI") {
      val (head, tail) = (0 until size).map(i => s"a + $i + 100 > 0").splitAt(size / 2)
      val raising = (head ++ Seq("a div b > -1000") ++ tail).mkString(" and ")
      checkNative(s"select id from chain where $raising", ansi(true))
      checkNative(s"select id from chain where b <> 0 and $raising", ansi(true), batch(7))
    }
  }

  // 9. Filter, Project, Filter nối tiếp trong một đoạn Rust.

  private val keepLayers: (String, String) = SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
    Seq(PushDownPredicates, PushPredicateThroughNonJoin, CombineFilters, CollapseProject)
      .map(_.ruleName).mkString(",")

  private val layered: Seq[(String, String)] = Seq(
    "cột cộng dồn qua ba tầng" ->
      """with l1 as (select id, a + b as s from chain where a > 0),
        |l2 as (select id, s, s * 2 as t from l1 where s > 3)
        |select id, t + s as r from l2 where t < 100""".stripMargin,
    "cột boolean và coalesce" ->
      """with l1 as (select id, a > b as g, coalesce(a, b) as m from chain)
        |select id, m, not g as h from l1 where g or m is null""".stripMargin,
    "lọc số chia 0 ở tầng dưới" ->
      """with l1 as (select id, a, b from chain where b <> 0),
        |l2 as (select id, a div b as q, a % b as m from l1)
        |select id, q + m as r from l2 where q >= m or m is null""".stripMargin,
    "cột IF chặn số chia 0" ->
      """with l1 as (select id, if(b = 0, null, a div b) as q from chain),
        |l2 as (select id, q from l1 where q > 0 or q is null)
        |select id, case when q > 1 then q else -q end as r from l2""".stripMargin,
    "cột lỗi mà tầng trên không loại dòng nào" ->
      """with l1 as (select id, a div b as q from chain)
        |select id, q + 1 as r from l1""".stripMargin)

  layered.foreach { case (name, query) =>
    test(s"Filter và Project nối tiếp: $name") {
      for (strict <- Seq(true, false)) {
        val plan = checkNative(query, keepLayers, ansi(strict))
        assert(nativePlans(plan).size == 1, plan.toString)
      }
      checkNative(query, keepLayers, ansi(true), wholeStage(false), batch(5))
    }
  }

  // 10. Lỗi phải là lỗi của dòng đầu tiên.

  // Mỗi nhánh ném một lỗi khác nhau nên chọn sai dòng sẽ lộ ra.
  private val branchColumns = "if(k = 1, a div b, 0) as r1, if(k = 2, a + c, 0) as r2, " +
    "if(k = 3, a * c, 0) as r3, if(k = 4, - a, 0) as r4"

  private val branchCase = "case when k = 1 then a div b when k = 2 then a + c " +
    "when k = 3 then a * c when k = 4 then - a else a end"

  badRows.foreach { case (table, bad) =>
    test(s"dòng lỗi đầu tiên khi nhiều nhánh cùng lỗi: $table, ANSI") {
      val queries = Seq(
        s"select id, $branchColumns from $table",
        s"select id, $branchCase as r from $table",
        s"select id from $table where $branchCase > 0")
      for (query <- queries; size <- Seq(7, 4096)) {
        checkNative(query, ansi(true), batch(size))
      }
      val first = bad.keys.min
      // LIMIT dừng ngay trước dòng lỗi thì thành công, lấy thêm một dòng thì lỗi.
      Seq(first, first + 1).foreach { n =>
        checkNative(s"${queries.head} limit $n", ansi(true))
      }
      checkNative(queries.head, ansi(true), wholeStage(false))
    }
  }

  // 11. Kiểu và collation chưa hỗ trợ.

  private def checkAllFallback(
      table: String, exprs: Seq[String], reason: FallbackReason.Value): Unit =
    exprs.foreach(e => checkFallback(s"select id, $e as r from $table", reason))

  test("DECIMAL trong so sánh, COALESCE, CASE, IS NULL quay về Spark") {
    checkAllFallback("decimals", Seq("x = y", "x <=> y", "x < y", "x >= y", "coalesce(x, y)",
      "case when id > 1 then x else y end", "x is null", "x is not null"),
      FallbackReason.EXPRESSION)
    Seq("x > y", "x is null").foreach { condition =>
      checkFallback(s"select * from decimals where $condition", FallbackReason.EXPRESSION)
    }
  }

  test("chuỗi collation khác nhị phân quay về Spark") {
    checkAllFallback("collated", Seq("s = t", "s <=> t", "s < t", "s in ('a', 'B')",
      "coalesce(s, t)", "case when id > 1 then s else t end", "s is null"),
      FallbackReason.COLLATION)
    checkFallback("select * from collated where s = t", FallbackReason.COLLATION)
  }

  test("ARRAY và STRUCT trong so sánh quay về Spark") {
    checkAllFallback("nested",
      Seq("c = d", "c <=> d", "c < d", "e = f", "e <=> f", "e >= f"), FallbackReason.DATA_TYPE)
    Seq("c = d", "e < f").foreach { condition =>
      checkFallback(s"select * from nested where $condition", FallbackReason.DATA_TYPE)
    }
  }
}
