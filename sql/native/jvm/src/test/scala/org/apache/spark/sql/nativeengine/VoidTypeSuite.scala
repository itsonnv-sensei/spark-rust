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

/** Hằng NULL kiểu void, tắt các luật gộp hằng để Cast từ void còn lại trong kế hoạch. */
class VoidTypeSuite extends NativeEngineTestBase {

  private val rules = Seq("ConstantFolding", "NullPropagation", "SimplifyCasts",
    "SimplifyConditionals", "BooleanSimplification", "ReplaceNullWithFalseInPredicate")
    .map("org.apache.spark.sql.catalyst.optimizer." + _)
    .mkString(",")

  test("hằng void trong so sánh, logic, rẽ nhánh, hàm chuỗi và mảng") {
    withTempView("t") {
      createData("t", "select cast(id as int) i, id % 2 = 0 b, cast(id as string) s from range(20)")
      Seq("i < null", "i <=> null", "b and null", "b or null", "not null",
        "coalesce(null, i, null)", "nvl2(null, i, 1)", "nullifzero(i)", "zeroifnull(null) + i",
        "concat_ws(null, s, 'x')", "contains(s, null)", "array(i, null)",
        "array_contains(array(i, null), 2)", "cast(null as array<int>)",
        "decode(i, null, 'a', 1, 'b', 'c')").foreach { expr =>
        withClue(s"$expr: ") {
          checkNative(s"select $expr from t", SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> rules)
        }
      }
    }
  }

  test("cột kiểu void đi qua các toán tử") {
    withTempView("v") {
      createData("v", "select id, null as n, named_struct('a', null, 'b', id) as s, " +
        "array(null, null) as xs from range(30)")
      Seq(
        "select id + 1, n, s, xs, null as m from v where id > 3",
        "select n is null, n is not null, n = null, n <=> null, coalesce(n, id), " +
          "cast(n as int), cast(n as string), if(id > 5, n, null), s.a, s.b, hash(n, id) from v",
        "select n, count(*), count(n), sum(n), avg(n), min(n), max(id) from v group by n",
        "select id % 3 as k, sum(n), regr_sxy(id, n), first(n) from v group by id % 3",
        "select id, n, s from v order by n, s.a, id desc",
        "select a.id, b.n from v a left join v b on a.n = b.n and a.id = b.id",
        "select a.id, b.n from v a join v b on a.n <=> b.n and a.id = b.id",
        "select id, row_number() over (partition by n order by id) as r, " +
          "lag(n) over (order by id) as l from v").foreach { query =>
        withClue(s"$query: ")(checkNative(query))
      }
    }
  }
}
