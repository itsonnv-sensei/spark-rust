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

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.ExistenceJoin
import org.apache.spark.sql.internal.SQLConf

/** Broadcast nested loop join phải giữ dòng bên dựng. */
class LoopJoinBuildSideSuite extends NativeEngineTestBase {

  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noAuto = SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1"
  private val confs = Seq(noAqe, noAuto)

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("lb_l", "select id, if(id % 7 = 0, null, id % 13) as v, " +
      "if(id % 5 = 0, null, concat('l', id)) as s from range(40)", 4)
    createData("lb_r", "select id, if(id % 4 = 0, null, id % 17) as v, " +
      "concat('r', id) as s from range(23)", 3)
  }

  private def condition = "l.v + 3 < r.v"

  /** Mọi loại nối phải giữ bên dựng, `%s` là bên trái, bên phải và điều kiện. */
  private def queries(left: String, right: String, on: String): Seq[String] = {
    val where = if (on.isEmpty) "" else s"on $on"
    Seq(
      s"select /*+ broadcast(l) */ * from $left l left join $right r $where",
      s"select /*+ broadcast(r) */ * from $left l right join $right r $where",
      s"select /*+ broadcast(l) */ * from $left l full join $right r $where",
      s"select /*+ broadcast(r) */ * from $left l full join $right r $where",
      s"select /*+ broadcast(l) */ * from $left l left semi join $right r $where",
      s"select /*+ broadcast(l) */ * from $left l left anti join $right r $where")
  }

  private def check(query: String, extra: (String, String)*): Unit = {
    val plan = checkNative(query, confs ++ extra: _*)
    assert(collectWithSubqueries(plan) { case p: NativeLoopBuildExec => p }.nonEmpty, plan)
  }

  test("có điều kiện và không điều kiện, có null, nhiều partition") {
    queries("lb_l", "lb_r", condition).foreach(check(_))
    queries("lb_l", "lb_r", "").foreach(check(_))
  }

  test("existence join dựng bên trái") {
    // Hint không tới được phép nối này nên cỡ bảng phải khiến Spark chọn bên trái
    val small = SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10000"
    Seq("l.id + 3 < r.v", "l.id % 5 = 0 and r.v is null").foreach { on =>
      Seq("lb_r", "(select * from lb_r where id < 0)").foreach { right =>
        val query = "select * from range(40) l " +
          s"where exists (select 1 from $right r where $on) or l.id % 3 = 0"
        val plan = checkNative(query, noAqe, small)
        assert(collectWithSubqueries(plan) {
          case p: NativeLoopBuildExec if p.joinType.isInstanceOf[ExistenceJoin] => p
        }.nonEmpty, plan)
      }
    }
  }

  test("batch nhỏ hơn số dòng dựng") {
    queries("lb_l", "lb_r", condition)
      .foreach(check(_, SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "5"))
  }

  test("bên dựng rỗng hoặc bên quét rỗng") {
    val noLeft = "(select * from lb_l where id < 0)"
    val noRight = "(select * from lb_r where id < 0)"
    Seq(condition, "").foreach { on =>
      queries(noLeft, "lb_r", on).foreach(check(_))
      queries("lb_l", noRight, on).foreach(check(_))
    }
  }

  test("thứ tự dòng giống Spark") {
    // Khung chung sắp lại dòng khi có exchange, kể cả broadcast, nên phải so riêng
    withSQLConf(confs: _*) {
      queries("lb_l", "lb_r", condition).foreach { query =>
        def rows(engine: Boolean): Seq[Row] =
          withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
            spark.sql(query).collect().toSeq
          }
        assert(rows(engine = true) == rows(engine = false), query)
      }
    }
  }

  test("kết quả đi tiếp vào toán tử Rust và shuffle") {
    check("select /*+ broadcast(l) */ r.v, count(*), sum(l.id) " +
      "from lb_l l full join lb_r r on l.v + 3 < r.v group by r.v")
  }

  test("bật AQE") {
    checkNative("select /*+ broadcast(l) */ * from lb_l l full join lb_r r on l.v + 3 < r.v",
      noAuto)
  }

  test("điều kiện lỗi ANSI ở một dòng quét") {
    val ansi = SQLConf.ANSI_ENABLED.key -> "true"
    val on = "r.v / (l.id - 13) < 100"
    // Dòng id 13 nằm ở bên trái, nên bên trái là bên dựng thì mọi cặp của dòng đó đều lỗi
    queries("lb_l", "lb_r", on).foreach { query =>
      checkNativeFails(query, "DIVIDE_BY_ZERO", confs :+ ansi: _*)
    }
  }
}
