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

/** Các hàm trên ARRAY, split và sequence phải giống Spark tới từng bit. */
class ArrayFunctionSuite extends NativeEngineTestBase {

  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"
  private val losAngeles = SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles"

  override def beforeAll(): Unit = {
    super.beforeAll()
    def items(kind: String): String = kind match {
      case "int" => "cast((i * 7 + id) % 5 as int)"
      case "double" => "element_at(array(0.0d, -0.0d, cast('NaN' as double), 1.5d, -2.5d, " +
        "cast('Infinity' as double)), cast((i * 5 + id) % 6 + 1 as int))"
      case "decimal" => "cast((i * 3 + id) % 4 - 1.5 as decimal(20, 3))"
      case "string" => "element_at(array('', 'a', 'é', 'ab', '😀'), " +
        "cast((i * 2 + id) % 5 + 1 as int))"
    }
    def list(kind: String, length: Int, seed: Int): String =
      s"if(id % 9 = $seed, null, filter(transform(sequence(0, $length), " +
        s"i -> if((i + id + $seed) % 4 = 0, null, ${items(kind)})), " +
        s"(x, i) -> i < (id + $seed) % ${length + 1}))"
    val columns = Seq("int" -> "i", "double" -> "d", "decimal" -> "m", "string" -> "s")
      .flatMap { case (kind, name) =>
        Seq(s"${list(kind, 6, 1)} as a$name", s"${list(kind, 4, 5)} as b$name")
      }
    createData("t", "select id, if(id % 7 = 0, null, cast(id % 5 as int)) as i, " +
      "element_at(array(0.0d, -0.0d, cast('NaN' as double), null), cast(id % 4 + 1 as int)) " +
      "as d, cast(id % 4 - 1.5 as decimal(20, 3)) as m, " +
      "element_at(array('', 'a', 'é', null), cast(id % 4 + 1 as int)) as s, " +
      s"cast(id % 9 - 4 as int) as k, ${columns.mkString(", ")} from range(120)")
    // Một partition thì dòng lỗi đầu tiên mới cố định
    createData("single", "select * from t", partitions = 1)
    createData("words", "select * from values " +
      "(0, 'a,b,,c,', ',', -1), (1, '', ',', 0), (2, null, ',', 2), (3, ',,', ',', 1), " +
      "(4, 'một 12 hai 345 ba', ' ', 3), (5, '😀a😀b', '😀', 2), (6, 'abc', null, 5), " +
      "(7, 'a1b22c333', '', -5) as t(id, s, sep, n)", partitions = 2)
    createData("ranges", "select id, cast(id % 11 - 5 as int) as a, cast(id % 7 as int) as b, " +
      "date_add(date'2024-01-31', cast(id * 13 as int)) as d1, " +
      "date_add(date'2024-01-31', cast(id * 29 as int)) as d2, " +
      "timestamp'2024-03-08 23:30:00' + make_dt_interval(0, cast(id as int)) as t1, " +
      "timestamp'2024-03-12 04:15:00' + make_dt_interval(0, cast(id * 3 as int)) as t2 " +
      "from range(40)")
    createData("one_range", "select * from ranges", partitions = 1)
  }

  private def check(query: String): Unit = withEachAnsiMode {
    checkNative(query)
    checkNative(query, smallBatch)
  }

  Seq("i", "d", "m", "s").foreach { c =>
    test(s"tìm, bỏ và so phần tử, cột $c") {
      check(s"select id, array_contains(a$c, $c), array_position(a$c, $c), " +
        s"array_remove(a$c, $c), array_min(a$c), array_max(b$c) from t")
    }

    test(s"sắp xếp, đảo, bỏ null, cột $c") {
      check(s"select sort_array(a$c), sort_array(a$c, false), sort_array(array_compact(a$c)), " +
        s"sort_array(array_compact(a$c), false), reverse(b$c), array_compact(b$c) from t")
    }

    test(s"phép tập hợp, cột $c") {
      check(s"select array_distinct(a$c), array_union(a$c, b$c), array_intersect(a$c, b$c), " +
        s"array_except(a$c, b$c), arrays_overlap(a$c, b$c) from t")
    }

    test(s"ghép, lặp, chèn, cắt, cột $c") {
      check(s"select concat(a$c, b$c, a$c), flatten(array(a$c, b$c)), array_repeat($c, k), " +
        s"array_repeat(b$c, 2), slice(a$c, if(k = 0, 1, k), abs(k)) from t")
      check(s"select array_append(a$c, $c), array_prepend(b$c, $c), " +
        s"array_insert(a$c, if(k = 0, 1, k), $c), arrays_zip(a$c, b$c), arrays_zip(a$c) from t")
    }
  }

  test("array_join") {
    check("select array_join(as, ','), array_join(as, ', ', 'N'), array_join(bs, s, s), " +
      "array_join(as, '') from t")
  }

  test("mảng của mảng và mảng của STRUCT") {
    check("select array_distinct(array(ad, bd, ad)), array_contains(array(ai, bi), ai), " +
      "sort_array(array(ad, bd, null)), array_max(array(ai, bi)) from t")
    check("select array_distinct(arrays_zip(ad, bs)), sort_array(arrays_zip(ad, bs), false), " +
      "array_min(arrays_zip(ai, bm)) from t")
  }

  test("số 0 âm và NaN khi mảng không chứa được null") {
    check("select sort_array(array(id * 1.0d, 0.0d, -0.0d, double('NaN'), -0.0d)), " +
      "sort_array(array(id * 1.0d, 0.0d, -0.0d, -id * 1.0d), false), " +
      "sort_array(array(float(id), float(0), float('-0.0'))) from range(20)")
  }

  test("array_insert với chỉ số âm kiểu cũ") {
    checkNative("select array_insert(ai, if(k = 0, 1, k), i), array_insert(as, -k - 5, s) " +
      "from t where k > -5", SQLConf.LEGACY_NEGATIVE_INDEX_IN_ARRAY_INSERT.key -> "true")
  }

  test("lỗi của slice, array_insert, array_repeat, sequence") {
    withEachAnsiMode {
      Seq("slice(ai, k, 2)", "slice(ai, 1, k)", "array_insert(ai, k, i)",
          "array_repeat(i, if(id = 50, 2147483647, 1))", "sequence(k, i, 1)",
          "sequence(k, i, k)", "sequence(1, k, -1)").foreach { e =>
        compare(s"select id, $e from single", Nil)
        compare(s"select id, $e from single limit 3", Nil)
      }
    }
  }

  test("map_sort trong nhóm theo MAP") {
    // Mã Spark sinh cho MapSort đọc null kiểu số thành 0, bản thông dịch giữ null
    val interpreted = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")
    val query = "select m, count(*) from (select map(k, i, k + 10, i) as m from t) group by m"
    compare(query, interpreted)
    compare(query, Nil)
    compare("select m, count(*) from (select map(k, s, k + 10, 'x') as m from t) group by m", Nil)
  }

  test("split") {
    check("select id, split(s, ','), split(s, ',', 2), split(s, '[0-9]+', 0), split(s, ',', n), " +
      "split(s, ''), split(s, '', 2), split(s, '[ ,]', -1) from words")
    check("select split_part(s, sep, 2), split_part(s, ',', -1), size(split(s, ',')) from words")
  }

  test("concat_ws nhận mảng") {
    check("select concat_ws(',', split(s, ' '), s, cast(null as string)), " +
      "concat_ws(sep, array(s, null, sep), array()), concat_ws(sep, s, split(s, ',')) from words")
  }

  test("sequence số nguyên") {
    check("select sequence(a, b), sequence(a, b, if(a <= b, 2, -2)), " +
      "sequence(cast(a as bigint), cast(b as bigint)), sequence(cast(a as tinyint), 5Y), " +
      "sequence(a, a, 0) from ranges")
  }

  Seq("UTC", "America/Los_Angeles", "Asia/Ho_Chi_Minh").foreach { zone =>
    test(s"sequence ngày giờ, múi giờ $zone") {
      val conf = SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone
      Seq("sequence(d1, d2)", "sequence(d1, d2, interval 1 month)",
          "sequence(d1, d2, interval 2 day)", "sequence(d2, d1, interval -1 month)",
          "sequence(d1, d2, make_interval(0, 1, 0, 3))", "sequence(d1, d2, interval '1' year)",
          "sequence(t1, t2)", "sequence(t1, t2, interval 1 day)",
          "sequence(t1, t2, interval '1 02:00:00' day to second)",
          "sequence(t1, t2, interval 5 hour)", "sequence(t2, t1, interval -1 day)",
          "sequence(cast(t1 as timestamp_ntz), cast(t2 as timestamp_ntz), interval 90 minute)")
        .foreach(e => checkNative(s"select id, $e from ranges", conf, smallBatch))
    }
  }

  test("sequence sai chiều với bước ngày giờ") {
    Seq("sequence(d2, d1, interval 1 month)", "sequence(d1, d2, interval 1 hour)",
        "sequence(t2, t1, interval 1 day)", "sequence(d2, d1, interval 1 day)").foreach { e =>
      compare(s"select $e from one_range where id > 3", Seq(losAngeles))
    }
  }

  test("kết quả lớn buộc phải chia batch") {
    // Shuffle giữ lại cột lớn, còn driver chỉ nhận vài số để khỏi hết heap
    checkNative("select id, size(r), length(r[0]), right(r[199], 5) from (select id, " +
      "array_repeat(concat(s, repeat('x', 60000)), 200) as r from t where id < 40 and s is " +
      "not null distribute by id)")
    checkNative("select id, size(sequence(0, 3000000)) from range(20)")
  }
}
