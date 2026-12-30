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
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.functions.udf

/** Biểu thức chưa có bản Rust được engine gửi về cho Spark tính theo lô. */
class HostExpressionSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key, "true")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    spark.udf.register("plus_one", (x: Int) => x + 1)
    spark.udf.register("label", (x: java.lang.Integer, s: String) =>
      if (x == null) null else s"$x-$s")
    spark.udf.register("explode_at", new HostExpressionSuite.FailsAtSeven)
    spark.udf.register("pair", (x: Int) => (x, Seq(x.toString, null), Map(x -> x.toDouble)))
    createData("t",
      "select cast(id as int) as id, cast(id % 5 as int) as g, " +
        "if(id % 7 = 3, null, concat('é', id)) as s, if(id % 11 = 0, null, id * 1.5D) as d, " +
        "cast(id as decimal(20, 3)) as m, timestamp_micros(id * 1000003) as ts " +
        "from range(0, 3000)")
  }

  /** Như checkNative, và tắt cấu hình thì phải có toán tử quay về Spark. */
  private def checkHosted(query: String): SparkPlan = {
    withSQLConf(NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key -> "false") {
      val frame = spark.sql(query)
      frame.collect()
      val missed = fallbacks(frame.queryExecution.executedPlan)
      assert(missed.exists(_.reason == FallbackReason.EXPRESSION), missed)
    }
    checkNative(query)
  }

  test("UDF trong Project với null và nhiều kiểu") {
    checkHosted("select id, plus_one(id), label(id, s), label(null, s), plus_one(id) * 2 from t")
    checkHosted("select id, pair(id), pair(id)._2[0], cast(plus_one(id) as string) from t")
  }

  test("UDF nhận DECIMAL, TIMESTAMP, ARRAY và STRUCT") {
    spark.udf.register("text_of", (x: java.math.BigDecimal, t: java.sql.Timestamp) => s"$x $t")
    spark.udf.register("total", (xs: Seq[Int]) => xs.sum)
    checkHosted("select id, text_of(m, ts), total(array(id, g)) from t")
  }

  test("hàm có sẵn chưa có bản Rust") {
    checkHosted("select id, xpath_string(concat('<a>', id, '</a>'), 'a[1]') from t")
    checkHosted("select id, sentences(concat('Xin chào ', id, '. Hai câu!')) from t")
  }

  test("UDF trong Filter chỉ tính ở dòng còn lại") {
    checkHosted("select id from t where id % 2 = 0 and explode_at(id) > 10")
    checkHosted("select id, if(id = 7, 0, explode_at(id)) from t")
    checkHosted("select id, case when id < 7 then explode_at(id) else -1 end from t")
  }

  test("UDF báo lỗi ở đúng dòng như Spark") {
    withEachAnsiMode {
      checkNativeFails("select explode_at(id) from t", "FAILED_EXECUTE_UDF")
      checkNativeFails("select id from t where explode_at(id) > 0", "FAILED_EXECUTE_UDF")
    }
    // Lỗi chia cho 0 ở dòng 3 đến trước lỗi UDF ở dòng 7
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      checkNativeFails("select explode_at(id), 1 div (id - 3) from t", "DIVIDE_BY_ZERO")
      checkNativeFails("select explode_at(id), 1 div (id - 9) from t", "FAILED_EXECUTE_UDF")
    }
  }

  test("UDF trong GROUP BY, ORDER BY và JOIN") {
    checkNative("select label(g, 'x'), count(*), sum(plus_one(id)) from t group by label(g, 'x')")
    checkNative("select id from t order by label(g, s), id")
    checkNative("select a.id, b.id from t a join t b on a.id = b.id and " +
      "plus_one(a.id) > plus_one(b.g)")
  }

  test("UDF với subquery và biến lambda") {
    checkNative("select plus_one(id + (select max(g) from t)) from t")
    checkNative("select transform(array(id, g), x -> plus_one(x)) from t")
  }

  test("variant_explode và unnest") {
    createData("docs", "select id, parse_json(case when id % 4 = 0 then null when id % 4 = 1 " +
      "then concat('[', id, ',{\"a\":null}]') else concat('{\"b\":', id, ',\"é\":[1]}') end) as v, " +
      "if(id % 5 = 0, null, sequence(1, id % 5)) as xs, array(concat('s', id), null) as ys " +
      "from range(500)")
    checkNative("select id, e.* from docs, lateral variant_explode(v) as e")
    checkNative("select id, e.key from docs, lateral variant_explode_outer(v) as e where id > 7")
    checkNative("select id, x from docs, lateral unnest(xs) as u(x)")
    checkHosted("select id, x, y from docs, lateral unnest(xs, ys) as u(x, y)")
    checkHosted("select id, x, y, n from docs left join lateral " +
      "unnest(xs, ys) with ordinality as u(x, y, n) on true")
  }

  test("một lô sinh ra quá nhiều dòng thì được chia nhỏ") {
    createData("wide", "select id, sequence(1, 20000) as xs from range(60)", partitions = 1)
    checkHosted("select count(*), sum(x), max(n) from wide, lateral unnest(xs, xs) with ordinality " +
      "as u(x, y, n)")
  }

  test("biểu thức không tất định vẫn do Spark chạy cả toán tử") {
    spark.udf.register("unstable", udf((x: Int) => x + 1).asNondeterministic())
    checkFallback("select id, unstable(id) from t", FallbackReason.NON_DETERMINISTIC)
  }

  test("tắt cấu hình thì toán tử có UDF chạy bằng Spark") {
    checkFallback("select plus_one(id) from t", FallbackReason.EXPRESSION,
      NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key -> "false")
  }

  test("batch nhỏ và kết quả lớn") {
    checkNative("select id, label(id, repeat(s, 200)) from t",
      "spark.sql.execution.arrow.maxRecordsPerBatch" -> "7")
  }
}

private object HostExpressionSuite {

  /** Lớp có tên cố định, vì tên của lambda trong thông báo lỗi đổi theo mỗi lần chạy. */
  class FailsAtSeven extends (Int => Int) with Serializable {
    override def apply(value: Int): Int =
      if (value == 7) throw new IllegalArgumentException("số bảy") else value
  }
}
