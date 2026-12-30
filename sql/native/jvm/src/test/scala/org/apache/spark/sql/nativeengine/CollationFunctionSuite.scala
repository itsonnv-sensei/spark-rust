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

import org.apache.spark.sql.internal.SQLConf

/** Hàm và hàm gộp trên chuỗi có collation LCASE, RTRIM phải giống Spark từng byte. */
class CollationFunctionSuite extends NativeEngineTestBase {

  // l, r là UTF8_LCASE, t, u là BINARY_RTRIM, v, w là LCASE_RTRIM, i là ICU
  private val families = Seq(("l", "r"), ("t", "u"), ("v", "w"))

  private val collations = Seq("utf8_lcase", "utf8_binary_rtrim", "utf8_lcase_rtrim")

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // Một partition để chuỗi đại diện khi bằng nhau không phụ thuộc thứ tự shuffle
    createData("coll2",
      """select id, g,
        |  a collate utf8_lcase l, b collate utf8_lcase r,
        |  a collate utf8_binary_rtrim t, b collate utf8_binary_rtrim u,
        |  a collate utf8_lcase_rtrim v, b collate utf8_lcase_rtrim w,
        |  a collate unicode_ci i
        |from values
        |  (1, 1, 'Abc', 'abc'), (2, 1, 'abc  ', 'ABC'), (3, 1, '', ' '), (4, 2, 'xBxbx', 'b'),
        |  (5, 2, 'aAaAa', 'AA'), (6, 2, 'a,b,c', ','), (7, 2, null, 'a'), (8, 3, 'a', null),
        |  (9, 3, 'ÉCOLE', 'école'), (10, 3, 'İstanbul', 'i̇stanbul'), (11, 3, 'ΣΑΣ', 'σας'),
        |  (12, 4, 'ab', 'AC  '), (13, 4, 'Đường Phố ĐƯỜNG', 'đường'), (14, 4, 'aÉbéc  ', 'É '),
        |  (15, 4, 'K1Kk', 'k'), (16, 5, 'İi̇İ', 'İ'), (17, 5, 'xi̇y', 'İ'), (18, 5, 'aİb', 'i'),
        |  (19, 6, null, null), (20, 1, 'ABC', 'abc '), (21, 1, 'aBC ', 'x'), (22, 2, '  ', 'a'),
        |  (23, 3, 'B,a,B , b', 'b'), (24, 4, 'ςσΣ', 'Σ')
        |as data(id, g, a, b)""".stripMargin, partitions = 1)
    createData("texts",
      """select id, s from values
        |  (1, '1'), (2, ' 2 '), (3, '2024-01-02'), (4, 'TRUE'), (5, '1.50  '), (6, 'x'),
        |  (7, ''), (8, null), (9, 'İ'), (10, '2024-01-02 03:04:05')
        |as data(id, s)""".stripMargin)
  }

  test("TRIM, LTRIM, RTRIM, BTRIM có và không có tập ký tự") {
    families.foreach { case (x, y) =>
      checkNative(
        s"""select id, trim(both $y from $x), trim(leading $y from $x),
           |  trim(trailing $y from $x), btrim($x, $y), trim($x), ltrim($x), rtrim($x),
           |  trim(both 'aBc ' from $x), trim(both 'İ' from $x), trim(leading 'i' from $x),
           |  trim(trailing 'σ ' from $x), trim(both '' from $x)
           |from coll2""".stripMargin)
    }
  }

  test("LOCATE, POSITION, TRANSLATE, FIND_IN_SET và SPLIT_PART") {
    families.foreach { case (x, y) =>
      checkNative(
        s"""select id, locate($y, $x), locate($y, $x, 2), locate($y, $x, 0), position($y in $x),
           |  translate($x, 'abİ', 'xy'), translate($x, $y, 'Z'), translate($x, 'aA', 'xy'),
           |  find_in_set($x, 'Abc,abc ,ΣΑΣ,,i̇'), find_in_set($y, $x),
           |  split_part($x, $y, 1), split_part($x, $y, 2), split_part($x, $y, -1),
           |  split_part($x, ',', 2), split_part($x, 'B', 1)
           |from coll2""".stripMargin)
    }
  }

  test("GREATEST, LEAST và NULLIF giữ đúng chuỗi gốc") {
    families.foreach { case (x, y) =>
      checkNative(
        s"""select id, greatest($x, $y), least($x, $y), greatest($x, $y, 'abc'),
           |  least($x, 'ABC', $y), nullif($x, $y), nullif($x, 'abc')
           |from coll2""".stripMargin)
    }
  }

  test("hàm chuỗi không phụ thuộc collation") {
    families.foreach { case (x, y) =>
      checkNative(
        s"""select id, concat($x, $y), concat_ws('-', $x, $y), concat_ws($y, array($x, 'z')),
           |  substring($x, 2, 3), left($x, 2), right($x, 2), length($x), octet_length($x),
           |  bit_length($x), reverse($x), lpad($x, 6, $y), rpad($x, 6, '*'), repeat($x, 2),
           |  hash($x), xxhash64($x, $y), hash(named_struct('k', $x))
           |from coll2""".stripMargin)
    }
    checkNative("select id, initcap(t), initcap(u) from coll2")
  }

  test("hàm ARRAY so chuỗi theo khoá collation") {
    families.foreach { case (x, y) =>
      val left = s"array($x, $y, 'ABC', null, $x)"
      val right = s"array($y, 'abc ', '')"
      checkNative(
        s"""select id, array_contains($left, $y), array_contains($right, $x),
           |  array_position($left, $y), array_position($right, $x),
           |  arrays_overlap($left, $right), arrays_overlap(array($x), $right),
           |  array_distinct($left), array_remove($left, $y), array_union($left, $right),
           |  array_intersect($left, $right), array_except($left, $right),
           |  array_except($right, $left), sort_array($left), sort_array($left, false),
           |  array_min($left), array_max($left)
           |from coll2""".stripMargin)
      checkNative(
        s"""select id, array_distinct(if(g = 1, null, $left)), array_max(array($x)),
           |  array_contains(if(g = 2, null, $right), $x)
           |from coll2""".stripMargin)
    }
  }

  test("CAST giữa chuỗi có collation và số, ngày, BOOLEAN") {
    collations.foreach { collation =>
      checkNative(
        s"""select id, cast(id as string collate $collation),
           |  cast(id > 3 as string collate $collation),
           |  cast(date_add(date'2024-01-01', id) as string collate $collation),
           |  cast(cast(id as decimal(10,2)) as string collate $collation),
           |  try_cast(s collate $collation as int), try_cast(s collate $collation as date),
           |  try_cast(s collate $collation as boolean),
           |  try_cast(s collate $collation as decimal(10,2)),
           |  try_cast(s collate $collation as double),
           |  try_cast(s collate $collation as timestamp_ntz)
           |from texts""".stripMargin)
    }
  }

  test("min, max, min_by, max_by, collect_set theo khoá collation") {
    families.foreach { case (x, y) =>
      checkNative(
        s"""select g, min($x), max($x), min_by(id, $x), max_by(id, $x), min_by($x, id),
           |  max_by($y, $x), collect_set($x), collect_set($y)
           |from coll2 group by g order by g""".stripMargin)
      checkNative(
        s"""select min($x), max($x), max_by($y, $x), min_by(id, $x),
           |  sort_array(collect_set($x)), collect_set($y)
           |from coll2""".stripMargin)
      checkNative(
        s"select min($x), max_by(id, $x), collect_set($x) from coll2 where id > 100",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
      checkNative(s"select g, max($x), count(distinct $y) from coll2 group by g order by g")
    }
  }

  test("window min, max, min_by, max_by từ đầu nhóm theo khoá collation") {
    families.foreach { case (x, y) =>
      checkNative(
        s"""select id, min($x) over w, max($x) over w, min_by(id, $x) over w,
           |  max_by($y, $x) over w, max($x) over (partition by g),
           |  min($y) over (partition by g order by id
           |    rows between unbounded preceding and current row)
           |from coll2
           |window w as (partition by g order by id)""".stripMargin)
    }
  }

  test("ICU, regex, khung window trượt và cấu hình băm cũ do Spark chạy") {
    Seq(
      "concat(i, i)", "greatest(i, i)", "trim(both 'b' from i)", "array_contains(array(i), i)",
      "cast(id as string collate unicode)", "l rlike 'a.'", "split(l, 'b')", "initcap(l)"
    ).foreach { expression =>
      checkFallback(s"select $expression from coll2", FallbackReason.COLLATION)
    }
    checkFallback("select hash(l) from coll2", FallbackReason.COLLATION,
      SQLConf.COLLATION_AWARE_HASHING_ENABLED.key -> "true")
    Seq(
      "select id, max(l) over (order by id rows between 1 preceding and current row) from coll2",
      "select max(i) from coll2",
      "select collect_set(i) from coll2"
    ).foreach { query =>
      val (_, plan) = compare(query, Nil)
      assert(fallbacks(plan).exists(_.reason == FallbackReason.COLLATION), s"$query\n$plan")
    }
  }
}
