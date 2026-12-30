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

import org.apache.spark.sql.execution.GenerateExec
import org.apache.spark.sql.internal.SQLConf

/** explode, posexplode, inline, stack và ReplicateRows chạy bằng Rust. */
class GenerateSuite extends NativeEngineTestBase {

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"
  private val variants = Seq(Nil, Seq(smallBatch), Seq(noAqe, noCodegen))

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("t", "select id, cast(id % 5 as int) as g, concat('s', id) as s, " +
      "if(id % 7 = 0, null, filter(transform(sequence(0, 5), i -> if((i + id) % 4 = 0, null, " +
      "cast(i * id as int))), (x, i) -> i < id % 6)) as a, " +
      "if(id % 6 = 0, null, filter(transform(sequence(0, 3), i -> if((i + id) % 5 = 0, null, " +
      "struct(i * id as p, concat('é', i) as q))), (x, i) -> i < id % 4)) as st, " +
      "if(id % 8 = 0, null, map_from_arrays(transform(sequence(0, 3), i -> concat('k', i)), " +
      "transform(sequence(0, 3), i -> if((i + id) % 3 = 0, null, i + id)))) as m, " +
      "transform(sequence(0, 2), i -> sequence(0, i)) as aa from range(100)")
    createData("u", "select id, concat('s', id) as s from range(40, 160)")
    // Một partition thì dòng lỗi đầu tiên mới cố định
    createData("single", "select * from t", partitions = 1)
  }

  /** Bắt buộc không còn GenerateExec của Spark. */
  private def check(query: String): Unit = variants.foreach { confs =>
    val plan = checkNative(query, confs: _*)
    val left = collectWithSubqueries(plan) { case g: GenerateExec => g }
    assert(left.isEmpty, plan)
  }

  test("explode và posexplode trên ARRAY") {
    Seq("explode", "explode_outer", "posexplode", "posexplode_outer").foreach { f =>
      check(s"select id, s, $f(a) from t")
      check(s"select $f(aa) from t")
    }
  }

  test("explode trên MAP") {
    Seq("explode", "explode_outer", "posexplode", "posexplode_outer").foreach { f =>
      check(s"select id, $f(m) from t")
    }
  }

  test("inline") {
    check("select id, inline(st) from t")
    check("select id, inline_outer(st) from t")
  }

  test("stack") {
    check("select id, stack(2, id, s, a, cast(g as bigint), concat(s, 'x')) from t")
    check("select stack(5, s, 'x', null) from t")
  }

  test("nhiều lateral view, lọc và gộp phía trên") {
    check("select id, x, y from t lateral view explode(a) v as x " +
      "lateral view outer explode(st) w as y")
    check("select x, count(*), min(id) from t lateral view explode(a) v as x " +
      "where x > 3 group by x")
    check("select id, x.p, y from t lateral view explode(st) v as x " +
      "lateral view posexplode(m) w as i, k, y where i > 0")
  }

  test("EXCEPT ALL và INTERSECT ALL") {
    check("select s from (select s from t union all select s from t) except all select s from u")
    check("select s from t intersect all select s from (select s from u union all " +
      "select s from u)")
  }

  test("mảng dài hơn một batch và LIMIT") {
    check("select id, count(e), sum(e), min(e), max(e) from (select id, " +
      "explode(sequence(1, 25000 + cast(id as int))) as e from range(3)) group by id")
    checkNative("select explode(array(1, 2, 3)) from range(10000)")
    compare("select id, explode(sequence(1, 1000000)) from range(3) limit 10", Nil)
  }

  test("cột chuỗi lớn được nhân bản theo từng batch") {
    checkNative("select e, sum(length(big)), min(substr(big, 299990)) from (select " +
      "repeat(s, 100000) as big, explode(sequence(1, 300)) as e from t where id in (3, 60)) " +
      "group by e")
  }

  test("lỗi ở dòng giữa") {
    Seq("", " limit 1", " limit 40").foreach { limit =>
      compare(s"select explode(array(id, 100 div (id - 50))) from single$limit", Seq(ansi))
      compare(s"select id, explode(sequence(0, id, 10 - id)) from single$limit", Seq(ansi))
    }
  }
}
