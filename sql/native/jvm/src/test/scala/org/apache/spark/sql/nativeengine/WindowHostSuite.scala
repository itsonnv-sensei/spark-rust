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

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.sql.{Encoder, Encoders}
import org.apache.spark.sql.expressions.Aggregator
import org.apache.spark.sql.functions.udaf

/** Hàm gộp trong window mà engine nhờ JVM tính. */
class WindowHostSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key, "true")

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    registerSparkOnly()
    spark.udf.register("fail_on_1000", udaf(WindowHostSuite.FailOn1000))
    createData("t",
      """select id, cast(id % 3 as int) as g, cast(id % 11 as int) as o,
        |  if(id % 13 = 0, null, id % 7) as v, concat('s', cast(id % 5 as string)) as s
        |from range(0, 200)""".stripMargin)
    createData("bad",
      "select id, id % 3 as g, if(id = 100, 1000, id % 7) as v from range(0, 200)")
  }

  private val frames = Seq(
    "partition by g",
    "partition by g order by o, id rows between unbounded preceding and current row",
    "partition by g order by o",
    "partition by g order by o, id rows between 3 preceding and 1 following",
    "partition by g order by o, id rows between current row and unbounded following",
    "partition by g order by o, id rows between 100 following and 101 following",
    "partition by g order by o, id rows between 2 following and 4 following",
    "partition by g order by o range between 2 preceding and 1 following")

  private val functions = Seq(
    "spark_sum(coalesce(v, 0L))",
    "percentile(v, 0.5)",
    "percentile_approx(v, 0.3)",
    "approx_count_distinct(s)",
    "mode(v)",
    "collect_set(struct(v, s))",
    "hll_sketch_agg(v)",
    "count_min_sketch(v, 0.5D, 0.5D, 1)",
    "percentile(v, 0.5) filter (where o > 3)")

  frames.foreach { frame =>
    test(s"hàm JVM tính cùng hàm có sẵn: $frame") {
      // Spark không cho median có ORDER BY hoặc khung
      val whole = if (frame == "partition by g") Seq("median(v)") else Nil
      val hosted = (functions ++ whole).zipWithIndex.map { case (f, i) => s"$f over w as h$i" }
      checkNative(
        s"""select id, ${hosted.mkString(", ")},
           |  count(*) over w as c, sum(v) over w as total, max(s) over w as top
           |from t window w as ($frame)""".stripMargin)
    }
  }

  test("nhóm lớn hơn một batch") {
    checkNative(
      """select id, percentile(id, 0.9) over w, approx_count_distinct(id) over w
        |from range(0, 30000, 1, 3) window w as (partition by id % 2 order by id)""".stripMargin)
  }

  test("nhiều nhóm nhỏ xen nhóm lớn hơn một batch") {
    createData("small",
      """select id, if(id % 5 = 0, 0, cast(id / 3 as int)) as g, id % 17 as v
        |from range(0, 30000, 1, 2)""".stripMargin)
    Seq(
      "partition by g",
      "partition by g order by id",
      "partition by g order by id rows between 1 preceding and 1 following").foreach { frame =>
      checkNative(
        s"""select id, percentile(v, 0.5) over w, spark_sum(v) over w,
           |  collect_set(struct(v)) over w, row_number() over (partition by g order by id)
           |from small window w as ($frame)""".stripMargin)
    }
  }

  test("dữ liệu rỗng") {
    // Điều kiện chỉ biết sai khi chạy, và AQE không được rút kế hoạch thành rỗng
    checkNative(
      "select id, percentile(v, 0.5) over (partition by g) from t where v > id + 1000",
      "spark.sql.adaptive.enabled" -> "false")
  }

  test("cây phân đoạn bật thì hàm không phụ thuộc thứ tự vẫn chạy bằng Rust") {
    checkNative(
      """select id, count(v) over w, min(v) over w, max(v) over w, bit_xor(v) over w,
        |  percentile(v, 0.5) over w
        |from t window w as (partition by g order by o, id
        |  rows between 5 preceding and 5 following)""".stripMargin,
      "spark.sql.window.segmentTree.enabled" -> "true")
  }

  test("lỗi ở một dòng của hàm JVM tính") {
    Seq(
      "partition by g",
      "partition by g order by id",
      "partition by g order by id rows between 2 preceding and current row").foreach { frame =>
      checkNativeFails(
        s"select id, fail_on_1000(v) over ($frame) from bad", "INTERNAL_ERROR")
    }
  }
}

private object WindowHostSuite {

  /** Tổng báo lỗi khi gặp giá trị 1000. */
  object FailOn1000 extends Aggregator[Long, Long, Long] {
    override def zero: Long = 0L
    override def reduce(sum: Long, value: Long): Long = {
      if (value == 1000L) {
        throw SparkException.internalError("gặp giá trị 1000")
      }
      sum + value
    }
    override def merge(left: Long, right: Long): Long = left + right
    override def finish(sum: Long): Long = sum
    override def bufferEncoder: Encoder[Long] = Encoders.scalaLong
    override def outputEncoder: Encoder[Long] = Encoders.scalaLong
  }
}
