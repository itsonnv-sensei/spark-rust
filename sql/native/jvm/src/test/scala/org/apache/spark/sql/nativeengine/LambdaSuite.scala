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

/** Hàm nhận lambda phải giống Spark, kể cả dòng báo lỗi và phần tử null. */
class LambdaSuite extends NativeEngineTestBase {

  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("t",
      """select id, if(id % 6 = 0, null, cast(id % 5 as int)) as b,
        |  if(id % 9 = 1, null, transform(sequence(1, cast(id % 5 as int) + 1),
        |    x -> if((x + id) % 4 = 0, null, cast((x * 7 + id) % 9 as int)))) as a,
        |  if(id % 8 = 2, array(), array(cast(id as int), null, 3)) as a2,
        |  array(array(1, cast(id as int)), null, array(), array(null, 2)) as aa,
        |  if(id % 7 = 3, null, map(cast(id as int), 1, -1, cast(id % 3 as int), -2, null)) as m,
        |  if(id % 4 = 1, map(), map(-1, 'p', cast(id + 1 as int), 'q')) as m2,
        |  transform(sequence(1, 4), x -> element_at(array(0.0d, -0.0d, cast('NaN' as double),
        |    2.5d, null), cast((x + id) % 5 + 1 as int))) as ds,
        |  array(concat('é', id % 3), null, '', 'z') as strs
        |from range(60)""".stripMargin)
    // Một partition thì dòng lỗi đầu tiên mới cố định
    createData("single", "select * from t", partitions = 1)
  }

  private def check(query: String, confs: (String, String)*): Unit = withEachAnsiMode {
    checkNative(query, confs: _*)
    checkNative(query, confs :+ smallBatch: _*)
  }

  private def checkErrors(expressions: String*): Unit = withEachAnsiMode {
    expressions.foreach { e =>
      Seq(Nil, Seq(smallBatch), Seq(noCodegen)).foreach { confs =>
        compare(s"select id, $e as r from single", confs)
        compare(s"select id, $e as r from single limit 2", confs)
      }
    }
  }

  test("transform dùng chỉ số và cột ngoài") {
    check("select id, transform(a, x -> x + 1), transform(a, (x, i) -> x + i + b), " +
      "transform(a, x -> b), transform(a, x -> 5), transform(strs, x -> concat(x, id)) from t")
  }

  test("filter và array_compact") {
    check("select id, filter(a, x -> x > b), filter(a, (x, i) -> i % 2 = 0), array_compact(a), " +
      "filter(a, x -> x is null), filter(strs, x -> length(x) > 0) from t")
  }

  test("exists và forall theo logic ba trạng thái và hai trạng thái") {
    Seq("true", "false").foreach { threeValued =>
      check("select id, exists(a, x -> x > 2), forall(a, x -> x > 2), " +
        "exists(a2, x -> x is null), forall(a, x -> x > b), " +
        "exists(a, x -> cast(null as boolean)) from t",
        SQLConf.LEGACY_ARRAY_EXISTS_FOLLOWS_THREE_VALUED_LOGIC.key -> threeValued)
    }
  }

  test("aggregate có trạng thái null, bước kết thúc và cột ngoài") {
    check("select id, aggregate(a, 0, (s, x) -> s + x + b, s -> s * 10), " +
      "aggregate(a, cast(null as int), (s, x) -> coalesce(s, 0) + coalesce(x, 1)), " +
      "aggregate(strs, '', (s, x) -> concat(s, coalesce(x, '-'))), " +
      "aggregate(a, named_struct('n', 0, 't', 0L), (s, x) -> " +
      "named_struct('n', s.n + 1, 't', s.t + coalesce(x, 0)), s -> s.t / s.n) " +
      "from t where size(a) > 0")
  }

  test("zip_with và lambda lồng nhau") {
    check("select id, zip_with(a, a2, (x, y) -> coalesce(x, 0) + coalesce(y, 0)), " +
      "zip_with(a, strs, (x, y) -> named_struct('x', x, 'y', y)), " +
      "transform(aa, v -> transform(v, x -> x + size(v) + b)), " +
      "transform(filter(aa, v -> exists(v, x -> x = 2)), v -> size(v)) from t")
  }

  test("các hàm trên MAP") {
    check("select id, map_filter(m, (k, v) -> v > k), map_filter(m, (k, v) -> v is null), " +
      "transform_values(m, (k, v) -> k + v), transform_keys(m, (k, v) -> k + 1000), " +
      "map_zip_with(m, m2, (k, x, y) -> concat_ws(',', k, x, y)) from t")
    check("select id, map_zip_with(map(-0.0d, id), map(0.0d, 2, cast('NaN' as double), 3), " +
      "(k, x, y) -> coalesce(x, 0) + coalesce(y, 0)) from t")
  }

  Seq("EXCEPTION", "LAST_WIN").foreach { policy =>
    test(s"transform_keys sinh khoá trùng hoặc null, chính sách $policy") {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> policy) {
        checkErrors("transform_keys(m, (k, v) -> k % 2)", "transform_keys(m, (k, v) -> v)",
          "transform_keys(map(-0.0d, id, 1.0d, 2L, 2.0d, 3L), (k, v) -> k)",
          "transform_keys(map(1.0d, id, 2.0d, 2L), (k, v) -> if(id > 30, 0.0d, -k))")
      }
    }
  }

  test("array_sort với hàm so mặc định, giảm dần và hàm so lạ") {
    check("select id, array_sort(a), array_sort(ds), array_sort(strs), array_sort(aa), " +
      "array_sort(array_compact(a), (l, r) -> " +
      "case when l < r then 1 when l > r then -1 else 0 end) from t")
    withEachAnsiMode {
      compare("select id, array_sort(array_compact(a), (l, r) -> l - r) from t", Nil)
    }
  }

  test("lỗi trong thân lambda chỉ báo khi Spark tính tới phần tử đó") {
    checkErrors("transform(a, x -> x * 536870912)", "transform(a, x -> 10 div x)",
      "exists(a, x -> 10 div x > 100)", "exists(array(1, 0), x -> 1 / x > 0)",
      "forall(array(5, 0), x -> 1 / x > 1)", "forall(array(1, 0), x -> 1 / x > 0)",
      "filter(a, x -> 10 div x > 1)", "aggregate(a, 1, (s, x) -> s * (x + 90000))",
      "zip_with(a, a2, (x, y) -> x div y)", "transform_values(m, (k, v) -> k div v)",
      "map_filter(m, (k, v) -> k div v > 0)")
  }

  test("lambda trong Filter, GROUP BY và sau shuffle") {
    check("select size(filter(a, x -> x > 1)) as n, count(*), sum(aggregate(a2, 0, " +
      "(s, x) -> s + coalesce(x, 0))) from t where exists(a, x -> x > b) " +
      "group by size(filter(a, x -> x > 1))")
    check("select id, transform(a, x -> x + 1) from (select * from t distribute by b)")
  }
}
