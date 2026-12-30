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
import org.apache.spark.sql.nativeengine.serde.NativeTopKExec

/** Coalesce, Range, Sample, TopK và bảng cache phải cho đúng kết quả của Spark. */
class SmallOperatorSuite extends NativeEngineTestBase {

  private def createNumbers(): Unit = createData("numbers",
    """select cast(id as int) a, id % 17 k, if(id % 7 = 0, null, id * 3) n,
      |cast(id % 11 as double) d from range(5000)""".stripMargin)

  private def hasRange(plan: SparkPlan): Boolean =
    collect(plan) { case r: NativeRangeExec => r }.nonEmpty

  private def hasCoalesce(plan: SparkPlan): Boolean =
    collect(plan) { case c: NativeCoalesceExec => c }.nonEmpty

  private def hasTopK(plan: SparkPlan): Boolean = collect(plan) {
    case n: NativeExec if n.operators.exists(_.isInstanceOf[NativeTopKExec]) => n
  }.nonEmpty

  test("range chia partition như Spark") {
    Seq(
      "range(0, 10000, 3, 7)",
      "range(1, -2000, -2, 6)",
      "range(3, 15, 3, 20)",
      "range(-9223372036854775808, 9223372036854775807, 9223372036854775807, 100)",
      "range(9223372036854775800, 9223372036854775807, 3, 2)"
    ).foreach { source =>
      val plan = checkNative(s"select id, id > 5, spark_partition_id() from $source")
      assert(hasRange(plan), plan)
    }
  }

  test("range nhiều batch") {
    checkNative("select id % 10 from range(0, 100000, 1, 3)",
      "spark.sql.execution.arrow.maxRecordsPerBatch" -> "333")
  }

  test("coalesce chuyển thẳng batch") {
    createNumbers()
    Seq(1, 2, 10).foreach { n =>
      val plan = checkNative(s"select /*+ COALESCE($n) */ a + 1, n from numbers where a > 10")
      assert(hasCoalesce(plan), plan)
    }
    // Toán tử Rust phía trên đọc nhiều partition lần lượt trong một task
    checkNative(
      """select k, count(*), sum(n) from (
        |  select /*+ COALESCE(1) */ k, n from numbers where a > 10
        |) group by k order by k""".stripMargin)
  }

  test("lấy mẫu không hoàn lại cho đúng dòng của Spark") {
    createNumbers()
    Seq(1, 30, 70, 100).foreach { percent =>
      checkNative(
        s"select a + 1, n from numbers tablesample ($percent percent) repeatable (7)")
    }
    checkNative("select a + 1 from numbers tablesample (50 percent) repeatable (5) where k > 3")
  }

  test("lấy mẫu sau bước sắp xếp để Spark chạy") {
    createNumbers()
    checkPartlyNative(
      """select a + 1 from (select a from numbers sort by a)
        |tablesample (50 percent) repeatable (3) s""".stripMargin,
      FallbackReason.NON_DETERMINISTIC)
  }

  test("top K khi khoá sắp xếp chứa mọi khoá nhóm") {
    createNumbers()
    Seq(
      "select k, sum(n) s from numbers group by k order by s desc, k limit 5",
      "select k, d, count(*) c from numbers group by k, d order by c, k, d limit 9",
      "select k x, avg(d) m from numbers group by k order by m, x limit 4 offset 2"
    ).foreach { query =>
      val plan = checkNative(query)
      assert(hasTopK(plan), plan)
    }
  }

  test("top K có thể trùng khoá thì giữ nguyên") {
    createNumbers()
    // Các dòng trùng c giống hệt nhau nên kết quả vẫn so được
    val plan = checkNative(
      "select count(*) c, max(k - k) z from numbers group by k order by c limit 3")
    assert(!hasTopK(plan), plan)
  }

  test("đọc bảng cache dạng cột") {
    createNumbers()
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql(
        """select a, cast(a % 100 as tinyint) t, cast(a % 300 as smallint) s, n,
          |cast(d as float) f, if(k = 3, cast('NaN' as double), -d) e,
          |if(k = 5, null, k > 8) b from numbers""".stripMargin)
        .createOrReplaceTempView("cached_numbers")
      spark.catalog.cacheTable("cached_numbers")
      spark.table("cached_numbers").count()
    }
    try {
      checkNative("select a + 1, t, s, n, f, e, b from cached_numbers where a % 2 = 0")
      checkNative("select a, e, b from cached_numbers where a > 100",
        "spark.sql.execution.arrow.maxRecordsPerBatch" -> "77")
    } finally {
      spark.catalog.uncacheTable("cached_numbers")
    }
  }
}
