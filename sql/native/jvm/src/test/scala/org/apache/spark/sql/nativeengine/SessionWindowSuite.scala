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
import org.apache.spark.sql.execution.aggregate.{MergingSessionsExec, UpdatingSessionsExec}

/** Cửa sổ phiên của batch. Cần biểu thức PreciseTimestampConversion chạy được bằng Rust. */
class SessionWindowSuite extends NativeEngineTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("events",
      """select cast(id % 3 as int) k, timestamp_seconds((id * 37) % 5000) ts, id v
        |from range(400)""".stripMargin)
  }

  private def nativeOperators(plan: SparkPlan): Seq[SparkPlan] = nativePlans(plan).flatMap {
    case native: NativeExec => native.operators
    case _ => Nil
  }

  test("gộp phiên cùng các hàm gộp") {
    val plan = checkNative(
      "select k, session_window(ts, '1 minute') s, count(*), sum(v), min(v), max(ts), avg(v) " +
        "from events group by 1, 2")
    assert(nativeOperators(plan).exists(_.isInstanceOf[MergingSessionsExec]), plan.toString)
  }

  test("khoảng cách phiên thay đổi theo dòng") {
    checkNative(
      "select k, session_window(ts, case when k = 0 then '1 minute' when k = 1 " +
        "then '20 seconds' else '0 seconds' end) s, count(*) from events group by 1, 2")
  }

  test("hàm DISTINCT cần cập nhật phiên trước") {
    val plan = checkNative(
      "select k, session_window(ts, '2 minutes') s, count(distinct v % 5), sum(v) " +
        "from events group by 1, 2")
    assert(nativeOperators(plan).exists(_.isInstanceOf[UpdatingSessionsExec]), plan.toString)
  }

  test("phiên null do ROLLUP báo lỗi như Spark") {
    checkNativeFails("select k, session_window(ts, '1 minute') s, count(*) from events " +
      "group by k, session_window(ts, '1 minute') with rollup", "INTERNAL_ERROR")
  }

  test("một phiên kéo dài qua nhiều batch") {
    checkNative(
      "select session_window(ts, '1 day') s, count(distinct v), sum(v) from events group by 1",
      "spark.sql.execution.arrow.maxRecordsPerBatch" -> "32")
  }
}
