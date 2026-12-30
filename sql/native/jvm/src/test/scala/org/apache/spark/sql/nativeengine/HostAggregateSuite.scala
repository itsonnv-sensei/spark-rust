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

import scala.util.Random

import org.apache.spark.SparkConf
import org.apache.spark.sql.{Encoder, Encoders, Row}
import org.apache.spark.sql.expressions.{Aggregator, MutableAggregationBuffer}
import org.apache.spark.sql.expressions.UserDefinedAggregateFunction
import org.apache.spark.sql.functions.udaf
import org.apache.spark.sql.types._

/** Hàm gộp chưa có bản Rust: engine giữ bảng khoá, JVM giữ vùng đệm của từng nhóm. */
class HostAggregateSuite extends NativeEngineTestBase {

  import HostAggregateSuite._

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key, "true")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    registerSparkOnly()
    spark.udf.register("join_text", udaf(JoinText))
    spark.udf.register("mean_of", udaf(MeanOf))
    spark.udf.register("fails_at_seven", udaf(FailsAtSeven))
    createData("t",
      "select cast(id as int) as id, cast(id % 5 as int) as g, " +
        "if(id % 7 = 3, null, concat('é', id % 23)) as s, " +
        "if(id % 11 = 0, null, id * 1.5D) as d, " +
        "timestamp_micros(id * 1000003) as ts from range(0, 3000)")
  }

  /** Như checkNative, và tắt cấu hình thì GROUP BY phải quay về Spark. */
  private def checkHosted(query: String, confs: (String, String)*): Unit = {
    withSQLConf(confs :+ (NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key -> "false"): _*) {
      val frame = spark.sql(query)
      frame.collect()
      assert(fallbacks(frame.queryExecution.executedPlan).exists(_.reason !=
        FallbackReason.OPERATOR), query)
    }
    checkNative(query, confs: _*)
  }

  test("UDAF có và không có GROUP BY") {
    checkHosted("select g, spark_sum(id), count(*), sum(id) from t group by g")
    checkHosted("select spark_sum(id), mean_of(d) from t")
    // AQE thay phần không có dòng bằng LocalTableScan của Spark
    val noAqe = "spark.sql.adaptive.enabled" -> "false"
    checkHosted("select g, mean_of(d) from t where id < 0 group by g", noAqe)
    checkHosted("select spark_sum(id), count(id), mean_of(d) from t where id < 0", noAqe)
    checkHosted("select g, spark_sum(id) + 1 as total from t group by g having total > 10")
  }

  test("UDAF với DISTINCT, FILTER và nhiều khoá") {
    checkHosted("select g, spark_sum(id) filter (where id % 3 = 0) from t group by g")
    checkHosted("select g, count(distinct s), spark_sum(id) from t group by g")
    checkHosted("select g, s, spark_sum(id), max(d) from t group by g, s")
    checkHosted("select g, s, spark_sum(id) from t group by cube(g, s)")
    checkHosted("select g, spark_sum(distinct id % 13) from t group by g")
  }

  test("thứ tự dòng tới hàm giống Spark") {
    checkHosted("select join_text(s) from (select * from t order by id limit 100)")
    checkHosted("select g, join_text(s) from (select * from t order by id limit 100) group by g")
  }

  test("sketch của Spark") {
    checkHosted("select g, hll_sketch_estimate(hll_sketch_agg(id)) from t group by g")
    checkHosted("select hll_sketch_estimate(hll_union_agg(k)) from " +
      "(select hll_sketch_agg(id) as k from t group by g)")
    checkHosted("select g, theta_sketch_estimate(theta_sketch_agg(id)) from t group by g")
    checkNative("select g, hex(count_min_sketch(id, 0.1d, 0.9d, 1)) from t group by g")
    checkHosted("select approx_top_k(g, 3) from t")
  }

  test("hàm gom giá trị với kiểu engine chưa gộp được") {
    checkHosted("select g, sort_array(collect_set(struct(id % 3 as a, map_keys(map(g, id)) as b))) " +
      "from t group by g")
  }

  test("lỗi trong UDAF báo như Spark") {
    // Spark để nguyên ngoại lệ của UDAF, không bọc thành lỗi có mã
    val messages = Seq("false", "true").map { engine =>
      withSQLConf(NativeEngineConf.ENABLED.key -> engine) {
        val error = intercept[Exception](
          spark.sql("select g, fails_at_seven(id) from t group by g").collect())
        val root = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toSeq.last
        root.getClass.getName -> root.getMessage.linesIterator.next().split(": ").last
      }
    }
    assert(messages.head == messages.last)
    assert(messages.head._2.contains("gặp số 7"))
    // Đối số có thể lỗi đi cùng hàm khác thì để Spark vì thứ tự báo lỗi khác nhau
    checkPartlyNative("select spark_sum(1 div (id - 9)), sum(1 div (id - 3)) from t",
      FallbackReason.EXPRESSION, "spark.sql.ansi.enabled" -> "true")
  }

  test("UDAF kiểu cũ do ScalaUDAF tính vẫn đúng") {
    spark.udf.register("old_sum", new OldSum)
    compare("select g, old_sum(id) from t group by g", Nil)
  }

  test("batch nhỏ và chuỗi dài") {
    val word = new Random(7).alphanumeric.take(300).mkString
    checkHosted(s"select g, length(join_text(concat(s, '$word'))) from t group by g",
      "spark.sql.execution.arrow.maxRecordsPerBatch" -> "7")
  }
}

/** Bộ nhớ ngoài heap chỉ đủ cho một phần các nhóm. */
class HostAggregateSpillSuite extends SpillTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key, "true")

  test("thiếu bộ nhớ thì đổ đĩa, kết quả vẫn như Spark") {
    spark.udf.register("mean_of", udaf(HostAggregateSuite.MeanOf))
    spark.udf.register("join_text", udaf(HostAggregateSuite.JoinText))
    checkNative("select k, mean_of(v), count(*), length(join_text(t)) from (select " +
      "id * 7919 % 60000 as k, id * 0.5D as v, repeat(cast(id % 10 as string), 90) as t " +
      "from range(0, 180000, 1, 3)) group by k", "spark.sql.shuffle.partitions" -> "2")
    checkNoLeftover()
  }
}

private object HostAggregateSuite {

  /** Nối chuỗi theo thứ tự nhận được, để lộ ra khi engine đổi thứ tự dòng. */
  object JoinText extends Aggregator[String, String, String] {
    override def zero: String = ""
    override def reduce(text: String, value: String): String = s"$text,$value"
    override def merge(left: String, right: String): String =
      if (left.isEmpty) right else if (right.isEmpty) left else s"$left|$right"
    override def finish(text: String): String = text
    override def bufferEncoder: Encoder[String] = Encoders.STRING
    override def outputEncoder: Encoder[String] = Encoders.STRING
  }

  /** Vùng đệm là một STRUCT và kết quả có thể null. */
  object MeanOf extends Aggregator[java.lang.Double, (Double, Long), java.lang.Double] {
    override def zero: (Double, Long) = (0.0, 0L)
    override def reduce(sum: (Double, Long), value: java.lang.Double): (Double, Long) =
      if (value == null) sum else (sum._1 + value, sum._2 + 1)
    override def merge(left: (Double, Long), right: (Double, Long)): (Double, Long) =
      (left._1 + right._1, left._2 + right._2)
    override def finish(sum: (Double, Long)): java.lang.Double =
      if (sum._2 == 0) null else sum._1 / sum._2
    override def bufferEncoder: Encoder[(Double, Long)] =
      Encoders.tuple(Encoders.scalaDouble, Encoders.scalaLong)
    override def outputEncoder: Encoder[java.lang.Double] = Encoders.DOUBLE
  }

  object FailsAtSeven extends Aggregator[Int, Long, Long] {
    override def zero: Long = 0L
    override def reduce(sum: Long, value: Int): Long =
      if (value == 7) throw new IllegalStateException("gặp số 7") else sum + value
    override def merge(left: Long, right: Long): Long = left + right
    override def finish(sum: Long): Long = sum
    override def bufferEncoder: Encoder[Long] = Encoders.scalaLong
    override def outputEncoder: Encoder[Long] = Encoders.scalaLong
  }

  class OldSum extends UserDefinedAggregateFunction {
    override def inputSchema: StructType = new StructType().add("x", LongType)
    override def bufferSchema: StructType = new StructType().add("sum", LongType)
    override def dataType: DataType = LongType
    override def deterministic: Boolean = true
    override def initialize(buffer: MutableAggregationBuffer): Unit = buffer(0) = 0L
    override def update(buffer: MutableAggregationBuffer, input: Row): Unit =
      if (!input.isNullAt(0)) buffer(0) = buffer.getLong(0) + input.getLong(0)
    override def merge(left: MutableAggregationBuffer, right: Row): Unit =
      left(0) = left.getLong(0) + right.getLong(0)
    override def evaluate(buffer: Row): Any = buffer.getLong(0)
  }
}
