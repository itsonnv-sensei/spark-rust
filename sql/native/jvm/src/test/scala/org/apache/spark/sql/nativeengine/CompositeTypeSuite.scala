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

/** INTERVAL lịch, timestamp nano giây và VARIANT đi qua các toán tử của engine. */
class CompositeTypeSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.timestampNanosTypes.enabled", "true")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    createData("t",
      "select cast(id as int) as id, cast(id % 7 as int) as g, " +
        "if(id % 5 = 0, null, make_interval(id % 3, id, 0, -id, 0, 0, id / 7)) as i, " +
        "if(id % 6 = 0, null, cast(concat('2024-01-0', id % 9 + 1, ' 10:00:00.12345678', " +
        "id % 10) as timestamp_ntz(9))) as n, " +
        "if(id % 4 = 0, null, cast(concat('1969-12-0', id % 9 + 1, ' 23:59:59.00000012', " +
        "id % 10) as timestamp_ltz(9))) as l, " +
        "if(id % 3 = 0, null, parse_json(concat('{\"a\":', id, ',\"b\":[1,\"é\",null]}'))) as v " +
        "from range(0, 400)")
  }

  private val columns = Seq("i", "n", "l", "v")

  test("chuyển qua Project, Filter, LIMIT và UNION") {
    checkNative("select id + 1, i, n, l, v from t where id > 3")
    checkNative("select id, i, n, l, v from t where i is not null and v is null")
    checkNative("select id + 1 as x, i, n, l, v from t union all select g, i, n, l, v from t")
    checkNative("select * from (select id + 1, i, n, l, v from t) limit 17")
  }

  test("biểu thức điều kiện và hằng") {
    columns.foreach { c =>
      checkNative(s"select id, if(g > 3, $c, null), coalesce($c, first($c) over (order by id)) from " +
        s"(select id, g, $c from t where id < 0)", "spark.sql.adaptive.enabled" -> "false")
      checkNative(s"select case when g = 1 then $c when g = 2 then null else $c end from t")
      checkNative(s"select id, $c is null, $c is not null from t")
    }
    checkNative("select id, coalesce(i, make_interval(1, 2)), " +
      "coalesce(n, timestamp_ntz '2020-01-01 00:00:00.123456789'), " +
      "coalesce(v, parse_json('[1, {\"x\": 2.5}]')) from t")
  }

  test("nằm trong ARRAY, MAP và STRUCT") {
    columns.foreach { c =>
      checkNative(s"select id, array($c, null, $c), named_struct('x', $c, 'y', id), " +
        s"map(id, $c) from t")
      checkNative(s"select id, named_struct('x', $c, 'y', id).x, array($c, null)[0], " +
        s"size(array($c)), transform(array($c, null), x -> x is null) from t")
      checkNative(s"select id, e from t lateral view explode(array($c, null)) as e")
    }
  }

  test("qua shuffle và sort") {
    checkNative("select /*+ repartition(3, id) */ id, i, n, l, v from t")
    checkNative("select id, i, n, l, v from t order by g desc, id")
    checkNative("select id, n, l from t order by n desc nulls last, l, id")
    checkNative("select id, i, v from t order by id",
      "spark.sql.adaptive.enabled" -> "false", "spark.sql.codegen.wholeStage" -> "false")
  }

  test("timestamp nano giây làm khoá") {
    Seq("n", "l").foreach { c =>
      checkNative(s"select $c, count(*), min(id) from t group by $c")
      checkNative(s"select count(distinct $c) from t")
      checkNative(s"select a.id, b.id from t a join t b on a.$c = b.$c and a.id < b.id")
      checkNative(s"select /*+ merge(b) */ a.id, b.id from t a join t b on a.$c = b.$c")
      checkNative(s"select id, hash($c), xxhash64($c, id) from t")
      checkNative(s"select g, min($c), max($c), min_by(id, $c) from t group by g")
      checkNative(s"select id, $c = lag($c) over (partition by g order by $c, id), " +
        s"rank() over (partition by g order by $c) from t")
      checkNative(s"select id from t where $c > (select min($c) from t)")
    }
    checkNative("select id from t where n in (timestamp_ntz '2024-01-02 10:00:00.123456781', " +
      "timestamp_ntz '2024-01-03 10:00:00.123456782')")
  }

  test("hàm gộp và window chỉ chuyển giá trị") {
    columns.foreach { c =>
      checkNative(s"select g, first($c), last($c, true), count($c) from " +
        "(select * from t order by id) group by g", "spark.sql.shuffle.partitions" -> "1")
      checkNative(s"select g, max_by($c, id), min_by($c, id) from t group by g")
      checkNative(s"select id, lag($c) over (partition by g order by id), " +
        s"first_value($c) over (partition by g order by id) from t")
    }
  }

  test("broadcast join trả các kiểu này ở cả hai bên") {
    checkNative("select /*+ broadcast(b) */ a.id, a.i, a.n, b.l, b.v, b.i from t a " +
      "left join t b on a.id = b.g")
  }

  test("hàm chưa kê thì không coi giá trị là STRUCT") {
    checkFallback("select id, to_json(named_struct('v', v)) from t", FallbackReason.EXPRESSION)
    checkFallback("select id, hash(i, id) from t", FallbackReason.EXPRESSION)
  }

  test("biểu thức do Spark tính nhận và trả các kiểu này") {
    val hosted = NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key -> "true"
    checkNative("select id, cast(n as string), cast(l as string), cast(i as string), " +
      "cast(v as string), to_json(v), hash(i) from t", hosted)
    checkNative("select id, variant_get(v, '$.a', 'int'), n + interval 1 day, i * 2, " +
      "make_interval(id), parse_json(to_json(v)) from t", hosted)
  }
}
