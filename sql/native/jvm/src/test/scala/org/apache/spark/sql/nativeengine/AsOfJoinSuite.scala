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
import org.apache.spark.sql.{Column, Row}
import org.apache.spark.sql.execution.joins.SortMergeAsOfJoinExec
import org.apache.spark.sql.functions.lit

/** ASOF JOIN viết bằng SQL, gồm con trỏ lùi, tiến và chế độ giữ nhóm. */
class AsOfJoinSuite extends NativeEngineTestBase {

  // Một partition để thứ tự các dòng bằng nhau ở khoá ASOF giống nhau giữa hai lần chạy
  private val single = "spark.sql.shuffle.partitions" -> "1"

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.join.asofJoin.enabled", "true")
      .set("spark.sql.join.sortMergeAsOfJoin.enabled", "true")

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("l",
      """select cast(if(id % 11 = 0, null, id % 4) as int) k,
        |cast(if(id % 13 = 0, null, (id * 7) % 100) as int) t, id v from range(120)""".stripMargin,
      partitions = 1)
    createData("r",
      """select cast(if(id % 17 = 0, null, id % 3) as int) k,
        |cast(if(id % 19 = 0, null, (id * 5) % 60) as int) t, id w from range(150)""".stripMargin,
      partitions = 1)
  }

  private def checkAsOf(query: String): Unit = {
    val plan = checkNative(query, single)
    val joins = nativePlans(plan).flatMap {
      case native: NativeExec => native.operators
      case _ => Nil
    }
    assert(joins.exists(_.isInstanceOf[SortMergeAsOfJoinExec]), plan.toString)
  }

  Seq("", "left outer ").foreach { joinType =>
    test(s"bốn phép so ${joinType}có và không có khoá bằng") {
      for (op <- Seq(">=", ">", "<=", "<"); on <- Seq("on l.k = r.k", "")) {
        checkAsOf(s"select * from l ${joinType}asof join r match_condition (l.t $op r.t) $on")
      }
    }
  }

  test("cận dung sai chạy bằng con trỏ") {
    checkAsOf("select * from l left outer asof join r match_condition (l.t >= r.t) " +
      "on l.k = r.k and r.t >= l.t - 3")
    checkAsOf("select * from l left outer asof join r match_condition (l.t <= r.t) " +
      "on l.k = r.k and r.t <= l.t + 3")
  }

  test("điều kiện phụ phải giữ cả nhóm") {
    Seq(">=", "<").foreach { op =>
      checkAsOf(s"select * from l left outer asof join r match_condition (l.t $op r.t) " +
        "on l.k = r.k and r.w % 3 <> l.v % 3")
    }
  }

  test("khoá ASOF kiểu chuỗi và số thực") {
    createData("lf", "select if(id = 3, double('NaN'), if(id = 4, -0.0d, id / 2.0d)) t, " +
      "cast(id % 7 as string) s from range(20)", partitions = 1)
    createData("rf", "select if(id = 5, double('NaN'), if(id = 0, 0.0d, id / 3.0d)) t, " +
      "cast(id % 5 as string) s from range(20)", partitions = 1)
    checkAsOf("select * from lf left outer asof join rf match_condition (lf.t >= rf.t)")
    checkAsOf("select * from lf left outer asof join rf match_condition (lf.s <= rf.s)")
  }

  test("chiều gần nhất, con trỏ và chế độ giữ nhóm") {
    createData("ln", "select id % 3 k, id * 0.5d t, cast(id * 7 % 31 as decimal(9, 2)) d, id v " +
      "from range(60)", partitions = 1)
    createData("rn", "select id % 3 k, id * 1.5d - 3 t, cast(id * 5 % 37 as decimal(9, 2)) d, " +
      "id w from range(40)", partitions = 1)
    def rows(engine: Boolean, key: String, tolerance: Column, exact: Boolean): Seq[Row] =
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString, single) {
        val (left, right) = (spark.table("ln"), spark.table("rn"))
        val df = left.joinAsOf(right, left(key), right(key), left("k") === right("k"),
          "left", tolerance, exact, "nearest")
        val rows = df.collect().toSeq
        if (engine) {
          assert(nativePlans(df.queryExecution.executedPlan).exists {
            case native: NativeExec =>
              native.operators.exists(_.isInstanceOf[SortMergeAsOfJoinExec])
            case _ => false
          }, df.queryExecution.executedPlan.toString)
        }
        rows
      }
    for (key <- Seq("t", "d"); exact <- Seq(true, false); limited <- Seq(true, false)) {
      val limit = if (limited) lit(if (key == "t") 1.0d else new java.math.BigDecimal("2")) else null
      val expected = rows(engine = false, key, limit, exact)
      assert(rows(engine = true, key, limit, exact) == expected, s"$key $exact $limited")
      assert(expected.exists(!_.isNullAt(4)))
    }
  }

  test("tràn số ở cận dung sai báo đúng lỗi của Spark") {
    checkNativeFails(
      "select * from (select * from l where v = 1) a asof join r " +
        "match_condition (a.t >= r.t) on a.k = r.k and r.t >= a.t + 2147483647",
      "ARITHMETIC_OVERFLOW", single, "spark.sql.ansi.enabled" -> "true")
  }
}
