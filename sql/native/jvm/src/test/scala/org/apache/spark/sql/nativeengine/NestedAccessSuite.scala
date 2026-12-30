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

/** Dựng và lấy phần tử của ARRAY, MAP, STRUCT phải giống Spark tới từng bit. */
class NestedAccessSuite extends NativeEngineTestBase {

  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"
  private val lastWin = SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("t",
      """select id, cast(id as int) as a, if(id % 5 = 0, null, cast(id % 4 as int)) as b,
        |  cast(id % 6 - 3 as int) as i, if(id % 7 = 0, null, concat('k', id % 3)) as s,
        |  element_at(array(0.0d, -0.0d, cast('NaN' as double), 1.5d), cast(id % 4 + 1 as int))
        |    as d,
        |  if(id % 8 = 0, null, filter(array(id, null, id + 1, 7L), (x, j) -> j < id % 5)) as arr,
        |  if(id % 6 = 1, null, named_struct('f', id * 2, 'g', if(id % 3 = 0, null, 'chữ'))) as st,
        |  if(id % 9 = 2, null, array(named_struct('f', id, 'g', 'a'), null,
        |    named_struct('f', cast(null as bigint), 'g', 'b'))) as arr_st,
        |  if(id % 10 = 3, null, map('k0', id, 'k1', null, concat('x', id), id + 1)) as m,
        |  if(id % 4 = 3, map(), map('y', id)) as m2,
        |  if(id % 11 = 4, null, transform(sequence(1, cast(id % 4 + 1 as int)),
        |    x -> named_struct('key', concat('e', x), 'value', if(x = 2, null, x)))) as entries,
        |  element_at(array('a:1,b:2', '', 'a', 'a:1:2,,b', ':', 'é:😀,z:'), cast(id % 6 + 1 as int))
        |    as txt
        |from range(60)""".stripMargin)
    // Một partition thì dòng lỗi đầu tiên mới cố định
    createData("single", "select * from t", partitions = 1)
  }

  private def check(query: String, confs: (String, String)*): Unit = withEachAnsiMode {
    checkNative(query, confs: _*)
    checkNative(query, confs :+ smallBatch: _*)
  }

  /** Kết quả hoặc lỗi giống Spark, kể cả khi LIMIT dừng trước dòng lỗi. */
  private def checkErrors(expressions: String*): Unit = withEachAnsiMode {
    expressions.foreach { e =>
      Seq(Nil, Seq(smallBatch), Seq(noCodegen)).foreach { confs =>
        compare(s"select id, $e as r from single", confs)
        compare(s"select id, $e as r from single limit 2", confs)
      }
    }
  }

  test("dựng ARRAY và STRUCT") {
    check("select id, array(a, b, null), array(d), array(s, 'x'), struct(a, s), " +
      "named_struct('x', a, 'y', arr), array(st, null), array(arr, array(1L)) from t")
  }

  test("lấy trường của STRUCT và của mảng STRUCT") {
    check("select id, st.f, st.g, arr_st.f, arr_st.g, arr_st[0].f, named_struct('x', b).x, " +
      "st from t where st.g is not null or arr_st.f[0] > 3")
  }

  test("lấy phần tử theo vị trí không báo lỗi") {
    check("select id, get(arr, i), get(arr, b), try_element_at(arr, if(i = 0, 1, i)), " +
      "array_size(arr), size(arr), size(m), cardinality(arr_st) from t")
    checkNative("select id, arr[i], element_at(arr, if(i = 0, 9, i)), " +
      "arr[cast(4294967297 as bigint)] from t", "spark.sql.ansi.enabled" -> "false")
  }

  test("lỗi vị trí ngoài phạm vi") {
    checkErrors("arr[i]", "element_at(arr, i)", "element_at(arr, -1)",
      "element_at(array(1, 2), a + 1)", "element_at(arr, 0)", "element_at(arr, i) + 1")
  }

  test("tra MAP") {
    check("select id, m[s], element_at(m, s), m['k1'], try_element_at(m, concat('x', id)), " +
      "element_at(map(1, 'a', 2, 'b'), b), map_contains_key(m, s) from t")
    check("select id, map(1.5d, 1, 0.0d, 2, cast('NaN' as double), 3)[d], " +
      "map(array(1, 2), 'x')[array(1, b)] from t")
  }

  test("khoá số 0 âm và NaN được chuẩn hoá khi dựng MAP") {
    check("select id, map(d, 1), map_keys(map(-0.0d, id)), " +
      "map(cast('NaN' as float), id)[cast('NaN' as float)] from t")
    checkErrors("map(-0.0d, 1, 0.0d, id)", "map(d, 1, 0.0d, 2)")
  }

  test("các hàm dựng và tách MAP") {
    check("select id, map(a, 1, a + 100, b), map_from_arrays(array(a, a + 1), array(s, 'z')), " +
      "map_from_entries(entries), map_concat(m, m2), map_keys(m), map_values(m), " +
      "map_entries(m), map_concat(m2) from t")
  }

  Seq("EXCEPTION", "LAST_WIN").foreach { policy =>
    test(s"khoá trùng và khoá null khi dựng MAP, chính sách $policy") {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> policy) {
        checkErrors("map(a, 1, 3, 2)", "map(s, 1)", "map(b, id, 9, 0)", "map_concat(m, m, m2)",
          "map_from_arrays(array(b, 1), array(1, 2))", "map_from_arrays(arr, array(1, 2))",
          "map_from_entries(array(struct(b as x, 1 as y), struct(2 as x, 2 as y)))",
          "map_from_entries(array_append(entries, " +
            "if(id = 40, null, named_struct('key', 'q', 'value', 1))))")
      }
    }
  }

  test("LAST_WIN giữ vị trí của lần gặp đầu") {
    check("select id, map(1, 'a', 2, 'b', 1, s), map_concat(m, map('k1', id, 'k0', 0L)), " +
      "map_from_entries(array(struct(1 as x, a as y), struct(1 as x, b as y))) from t", lastWin)
  }

  test("str_to_map") {
    check("select id, str_to_map(txt), str_to_map(txt, ',', ':'), " +
      "str_to_map('p=1&q=2', '&', '='), str_to_map(txt, '::', '-') from t", lastWin)
    checkErrors("str_to_map(concat('a:1,', txt))")
  }

  test("sizeOfNull kiểu cũ và kiểu mới") {
    Seq("true", "false").foreach { legacy =>
      check("select id, size(arr), size(m), array_size(arr) from t",
        SQLConf.LEGACY_SIZE_OF_NULL.key -> legacy)
    }
  }

  test("kết quả lồng nhau đi tiếp qua lọc, nối, gộp và shuffle") {
    check("select m[s] as v, count(*), max(st.f) from t where size(arr) > 1 group by m[s]")
    check("select x.id, y.arr[0] from (select id, st.f as f from t) x join single y " +
      "on x.f = y.st.f and size(y.m) > 1", "spark.sql.ansi.enabled" -> "false")
  }
}
