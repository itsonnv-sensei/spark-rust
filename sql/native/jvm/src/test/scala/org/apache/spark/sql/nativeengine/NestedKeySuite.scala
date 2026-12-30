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

/** So sánh, sắp xếp, gộp, window và nối theo khoá ARRAY, STRUCT phải giống Spark. */
class NestedKeySuite extends NativeEngineTestBase {

  private val orders =
    Seq("asc nulls first", "asc nulls last", "desc nulls first", "desc nulls last")

  /** Cột a, b cùng kiểu mảng, s và r cùng kiểu struct, n lồng hai tầng. */
  private def nestedData(name: String, rows: Int): Unit = createData(name,
    s"""select id
       |, cast(id % 4 as int) as g
       |, case when id % 11 = 0 then null
       |       when id % 13 = 0 then cast(array() as array<int>)
       |       when id % 19 = 0 then array(cast(id % 3 as int))
       |       else array(cast(id % 3 as int), if(id % 5 = 0, null, cast(id % 4 as int))) end as a
       |, array(cast(id % 2 as int), if(id % 7 = 0, null, cast(id % 3 as int))) as b
       |, case when id % 17 = 0 then null
       |       else named_struct('x', if(id % 7 = 0, null, cast(id % 3 as int))
       |         , 'y', cast(id % 4 as string)) end as s
       |, named_struct('x', cast(id % 2 as int), 'y', cast(id % 5 as string)) as r
       |, array(named_struct('k', if(id % 9 = 0, null, id % 3)
       |       , 'v', array(cast(id % 2 as string)))) as n
       |from range($rows)""".stripMargin)

  /** Mảng và struct chứa NaN, -0.0, 0.0, vô cực và null. */
  private def floatData(name: String, rows: Int): Unit = {
    val values = "array(double('NaN'), double('-Infinity'), double('-0.0'), double('0.0')" +
      ", double('1.5'), cast(null as double), double('Infinity'))"
    createData(name,
      s"""select id
         |, cast(id % 3 as int) as g
         |, array(element_at($values, cast(id % 7 as int) + 1)) as f
         |, array(element_at($values, cast(id % 5 as int) + 1)) as h
         |, named_struct('d', element_at($values, cast(id % 7 as int) + 1)) as p
         |, named_struct('d', element_at($values, cast(id % 4 as int) + 1)) as q
         |from range($rows)""".stripMargin)
  }

  test("sáu phép so sánh và null an toàn trên mảng và struct") {
    nestedData("t", 300)
    checkNative("select id, a = b, a <=> b, a <> b, a < b, a <= b, a > b, a >= b from t")
    checkNative("select id, s = r, s <=> r, s < r, s <= r, s > r, s >= r, n = n from t")
    checkNative("select id from t where a < array(1, 2)")
    checkNative("select id from t where s >= named_struct('x', 1, 'y', '2')")
  }

  test("so sánh số thực bên trong coi NaN bằng nhau và hai số 0 bằng nhau") {
    floatData("tf", 200)
    checkNative("select id, f = h, f <=> h, f < h, f > h, p = q, p <= q, p >= q from tf")
    checkNative("select id from tf where f = array(double('0.0'))")
    checkNative("select id from tf where p > named_struct('d', double('Infinity'))")
  }

  test("IN với danh sách hằng mảng và struct") {
    nestedData("t", 200)
    checkNative("select id, a in (array(0, 1), array(1, cast(null as int))) from t")
    checkNative("select id, a in (array(0, 1), null) from t")
    checkNative("select id, s in (named_struct('x', 1, 'y', '1')" +
      ", named_struct('x', cast(null as int), 'y', '0')) from t")
    // Hơn 10 hằng thì Spark đổi thành InSet
    val many = (0 until 12).map(i => s"array($i % 3, $i % 4)").mkString(", ")
    checkNative(s"select id, a in ($many) from t")
    checkNative(s"select id, a not in ($many, null) from t")
  }

  test("greatest và least trên mảng và struct") {
    nestedData("t", 200)
    floatData("tf", 100)
    checkNative("select id, greatest(a, b), least(a, b), greatest(a, b, array(1)) from t")
    checkNative("select id, greatest(s, r), least(s, r) from t")
    checkNative("select id, greatest(f, h), least(f, h), greatest(p, q), least(p, q) from tf")
  }

  test("min và max trên mảng và struct, có và không có khoá nhóm") {
    nestedData("t", 300)
    floatData("tf", 200)
    checkNative("select g, min(a), max(a), min(s), max(s), min(n), max(n) from t group by g")
    checkNative("select min(a), max(a), min(s), max(s) from t")
    checkNative("select min(a), max(s) from t where id < 0")
    checkNative("select g, min(f), max(f), min(p), max(p) from tf group by g")
  }

  test("ORDER BY theo mảng và struct ở cả bốn hướng") {
    nestedData("t", 300)
    floatData("tf", 200)
    orders.foreach { order =>
      withClue(s"$order: ") {
        checkNative(s"select id, a from t order by a $order, id")
        checkNative(s"select id, s from t order by s $order, id")
        checkNative(s"select id, n, a from t order by n $order, a $order, id")
        checkNative(s"select id, f from tf order by f $order, id")
        checkNative(s"select id, p from tf order by p $order, id")
        checkNative(s"select id, a, g from t sort by g, a $order, id")
      }
    }
  }

  test("ORDER BY kèm LIMIT theo mảng") {
    nestedData("t", 200)
    floatData("tf", 100)
    compare("select a from t order by a desc limit 7", Nil)
    compare("select f from tf order by f limit 7", Nil)
    compare("select p from tf order by p desc nulls first limit 7", Nil)
  }

  test("khoá nhóm và khoá thứ tự của window là mảng, struct") {
    nestedData("t", 200)
    floatData("tf", 100)
    checkNative("select id, rank() over (partition by g order by a desc nulls last)" +
      ", dense_rank() over (partition by g order by a asc nulls last) from t")
    checkNative("select id, row_number() over (partition by s order by a, id)" +
      ", count(*) over (partition by a) from t")
    checkNative("select id, min(a) over (partition by g order by id)" +
      ", max(s) over (partition by g order by id) from t")
    checkNative("select id, rank() over (partition by f order by p desc)" +
      ", count(*) over (partition by p) from tf")
    orders.foreach { order =>
      checkNative("select * from (select id, a, row_number() over " +
        s"(partition by s order by a $order, id) as rn from t) where rn <= 2")
    }
  }

  test("GROUP BY và DISTINCT theo mảng, struct") {
    nestedData("t", 400)
    floatData("tf", 200)
    checkNative("select a, s, count(*), sum(id) from t group by a, s")
    checkNative("select n, count(*), max(id) from t group by n")
    checkNative("select distinct a, r from t")
    checkNative("select g, count(distinct a) from t group by g")
    checkNative("select f, count(*) from tf group by f")
    checkNative("select p, h, count(*) from tf group by p, h")
  }

  test("khoá nối là mảng, struct") {
    nestedData("t", 120)
    nestedData("u", 40)
    floatData("tf", 60)
    floatData("uf", 30)
    Seq("broadcast", "merge", "shuffle_hash").foreach { hint =>
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        withClue(s"$hint: ") {
          checkNative(s"select /*+ $hint(u) */ t.id, u.id from t join u on t.a = u.a")
          checkNative(s"select /*+ $hint(u) */ t.id, u.id from t left join u " +
            "on t.s = u.s and t.b < u.b")
          checkNative(s"select /*+ $hint(u) */ t.id, u.id from t join u on t.s <=> u.s")
          checkNative(s"select /*+ $hint(u) */ t.id from t left semi join u on t.n = u.n")
          checkNative(s"select /*+ $hint(u) */ t.id from t left anti join u on t.a = u.a")
          checkNative(s"select /*+ $hint(uf) */ tf.id, uf.id from tf join uf on tf.f = uf.f")
          checkNative(s"select /*+ $hint(uf) */ tf.id, uf.id from tf join uf on tf.p = uf.p")
        }
      }
    }
  }

  test("khoá chứa MAP vẫn do Spark chạy") {
    createData("m", "select id, struct(map(cast(id % 3 as int), 1)) as m from range(20)")
    val (_, plan) = compare("select m, count(*) from m group by m", Nil)
    assert(fallbacks(plan).exists(_.reason == FallbackReason.DATA_TYPE))
  }
}
