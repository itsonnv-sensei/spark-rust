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

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins.BaseJoinExec
import org.apache.spark.sql.internal.SQLConf

/** Điều kiện nối có thể lỗi, left single join và tích Descartes. */
class LoopJoinSuite extends NativeEngineTestBase {

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val noBroadcast = SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "2"

  private val errorConfs =
    Seq(Seq(ansi), Seq(ansi, noCodegen), Seq(ansi, noAqe), Seq(ansi, smallBatch))

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("lj_l", "select * from values (1, 1, 0), (2, 2, 0), (3, null, 0) as t(id, k, v)", 1)
    // Cặp khớp đứng trước cặp lỗi
    createData("lj_late", "select * from values (1, 5), (1, 0), (2, 7) as t(k, w)", 1)
    // Cặp lỗi đứng trước cặp khớp
    createData("lj_early", "select * from values (1, 0), (1, 5), (2, 7) as t(k, w)", 1)
    createData("lj_one", "select * from values (1, 5), (2, 7) as t(k, w)", 1)
    createData("cp_a", "select cast(id as int) as id, cast(id % 5 as int) as v, " +
      "concat('a', id) as s from range(23)")
    createData("cp_b", "select cast(id as int) as id, cast(id % 3 as int) as w, " +
      "concat('b', id) as s from range(11)", 2)
  }

  /** Không còn phép nối nào do Spark chạy. */
  private def assertNoSparkJoin(plan: SparkPlan): Unit = {
    val joins = collectWithSubqueries(plan) { case join: BaseJoinExec => join }
    assert(joins.isEmpty, plan)
  }

  private def checkJoin(query: String, confs: (String, String)*): Unit =
    assertNoSparkJoin(checkNative(query, confs: _*))

  private def semiQueries(hint: String, right: String, on: String): Seq[String] = {
    val condition = s"$on and 100 div (r.w - l.v) >= 0"
    Seq(
      s"select /*+ $hint(r) */ l.id from lj_l l left semi join $right r on $condition",
      s"select /*+ $hint(r) */ l.id from lj_l l left anti join $right r on $condition",
      s"select /*+ $hint(r) */ l.id from lj_l l where l.id > 9 or exists " +
        s"(select /*+ $hint(r) */ 1 from $right r where $condition)")
  }

  // Khoá bằng nhau dùng hash hoặc merge join, khoá so bằng hai bất đẳng thức dùng nested loop
  private val joins = Seq(
    "broadcast" -> "l.k = r.k",
    "merge" -> "l.k = r.k",
    "shuffle_hash" -> "l.k = r.k",
    "broadcast" -> "l.k <= r.k and r.k <= l.k")

  joins.foreach { case (hint, on) =>
    test(s"lỗi sau cặp khớp không được báo, $hint, $on") {
      semiQueries(hint, "lj_late", on).foreach { query =>
        errorConfs.foreach(confs => checkJoin(query, confs: _*))
      }
      // Bảng băm trả dòng cùng khoá theo thứ tự ngược nên cặp khớp lại đứng trước
      semiQueries(hint, "lj_early", on).foreach { query =>
        errorConfs.foreach { confs =>
          if (hint != "merge" && on == "l.k = r.k") {
            checkJoin(query, confs: _*)
          } else {
            checkNativeFails(query, "DIVIDE_BY_ZERO", confs: _*)
          }
        }
      }
    }

    test(s"left join tính mọi cặp, phần chỉ đọc bên trái được tính trước, $hint, $on") {
      val query = s"select /*+ $hint(r) */ l.id, r.w from lj_l l left join lj_late r on $on"
      errorConfs.foreach { confs =>
        checkNativeFails(s"$query and 100 div (r.w - l.v) >= 0", "DIVIDE_BY_ZERO", confs: _*)
        // Nested loop không tách điều kiện nên chỉ so với Spark
        compare(s"$query and 100 div (r.w - l.v) >= 0 and l.v > 0", confs)
      }
    }
  }

  test("left single join") {
    Seq("r.k = l.k", "r.k >= l.k and r.k <= l.k").foreach { on =>
      def query(table: String): String =
        s"select l.id, (select r.w from $table r where $on) as x from lj_l l"
      Seq(Seq(noAqe), Seq(noAqe, noCodegen), Seq(noAqe, smallBatch)).foreach { confs =>
        checkJoin(query("lj_one"), confs: _*)
        checkNativeFails(query("lj_late"), "SCALAR_SUBQUERY_TOO_MANY_ROWS", confs: _*)
      }
    }
  }

  // Giữ nguyên thứ tự dòng, vì tích Descartes của Spark có thứ tự xác định
  private def rows(query: String, engine: Boolean): Seq[String] =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      spark.sql(query).collect().toSeq.map(_.toString)
    }

  private def checkProduct(query: String, confs: (String, String)*): Unit = {
    val all = noBroadcast +: confs
    checkJoin(query, all: _*)
    withSQLConf(all: _*) {
      assert(rows(query, engine = true) == rows(query, engine = false), query)
    }
  }

  test("tích Descartes giữ thứ tự dòng của Spark") {
    Seq(Nil, Seq(smallBatch), Seq(noAqe, noCodegen)).foreach { confs =>
      checkProduct("select a.id, b.id, a.s, b.s from cp_a a cross join cp_b b", confs: _*)
      checkProduct(
        "select a.id, b.id, b.s from cp_a a join cp_b b on a.v < b.w", confs: _*)
    }
    checkProduct("select count(*) from cp_a cross join cp_b")
    checkProduct("select a.id, b.id from cp_a a cross join (select * from cp_b where w > 9) b")
    checkProduct("select a.id, b.id from (select * from cp_a where v > 9) a cross join cp_b b")
  }

  test("tích Descartes có bên phải lớn hơn một khối") {
    checkProduct("select count(*), sum(length(concat(a.s, b.s))) from cp_a a cross join " +
      "(select id, repeat('x', 100000) as s from range(100)) b")
  }

  test("điều kiện của tích Descartes báo lỗi như Spark") {
    errorConfs.foreach { confs =>
      checkNativeFails("select a.id, b.id from cp_a a join cp_b b on 100 div (a.v - b.w) > 0",
        "DIVIDE_BY_ZERO", noBroadcast +: confs: _*)
    }
  }
}
