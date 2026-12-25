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

import com.google.protobuf.ByteString

import org.apache.spark.{SparkEnv, SparkException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.nativeengine.proto.{Literal => ProtoLiteral}
import org.apache.spark.sql.types._

/** Lỗi ném lại phải giống hệt lỗi Spark báo khi tự chạy câu truy vấn. */
class ErrorReplaySuite extends NativeEngineTestBase {

  private val schema = new StructType()
    .add("b", ByteType).add("s", ShortType).add("i", IntegerType).add("l", LongType)
    .add("d", DoubleType).add("zero", IntegerType).add("one", IntegerType)
    .add("dec", DecimalType(38, 0))

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Đọc từ RDD để bộ tối ưu không tính sẵn biểu thức ở driver.
    val row = Row(Byte.MinValue, Short.MinValue, Int.MinValue, Long.MinValue, Double.NaN, 0, 1,
      new java.math.BigDecimal("9" * 38))
    spark.createDataFrame(spark.sparkContext.parallelize(Seq(row), 1), schema)
      .createOrReplaceTempView("t")
  }

  // Biểu thức gốc và lỗi mẫu phải lấy từ Spark, không phải từ engine.
  private val sparkOnly: Seq[(String, String)] =
    Seq("spark.sql.ansi.enabled" -> "true", NativeEngineConf.ENABLED.key -> "false")

  private def integral(v: Long): ProtoLiteral = ProtoLiteral.newBuilder().setIntegral(v).build()

  private def double(v: Double): ProtoLiteral = ProtoLiteral.newBuilder().setDouble(v).build()

  /** Biểu thức của câu truy vấn, sau khi tuần tự hoá như lúc gửi tới executor. */
  private def shipped(expr: String): Expression = {
    val plan = spark.sql(s"select $expr as c from t").queryExecution.executedPlan
    val original = plan.collectFirst {
      case ProjectExec(Seq(Alias(child, _)), _) => child
    }.getOrElse(fail(s"Không tìm thấy biểu thức trong kế hoạch:\n$plan"))
    val serializer = SparkEnv.get.closureSerializer.newInstance()
    serializer.deserialize[Expression](serializer.serialize(original))
  }

  private val cases = Seq(
    ("i / zero", Seq(double(Int.MinValue), double(0)), "DIVIDE_BY_ZERO"),
    ("l div zero", Seq(integral(Long.MinValue), integral(0)), "DIVIDE_BY_ZERO"),
    ("l div (0 - one)", Seq(integral(Long.MinValue), integral(-1)), "ARITHMETIC_OVERFLOW"),
    ("i % zero", Seq(integral(Int.MinValue), integral(0)), "REMAINDER_BY_ZERO"),
    ("pmod(i, zero)", Seq(integral(Int.MinValue), integral(0)), "REMAINDER_BY_ZERO"),
    ("b + b", Seq(integral(Byte.MinValue), integral(Byte.MinValue)), "BINARY_ARITHMETIC_OVERFLOW"),
    ("s * s", Seq(integral(Short.MinValue), integral(Short.MinValue)),
      "BINARY_ARITHMETIC_OVERFLOW"),
    ("i - one", Seq(integral(Int.MinValue), integral(1)), "ARITHMETIC_OVERFLOW"),
    ("l + l", Seq(integral(Long.MinValue), integral(Long.MinValue)), "ARITHMETIC_OVERFLOW"),
    ("-i", Seq(integral(Int.MinValue)), "ARITHMETIC_OVERFLOW"),
    ("abs(l)", Seq(integral(Long.MinValue)), "ARITHMETIC_OVERFLOW"),
    ("cast(i as tinyint)", Seq(integral(Int.MinValue)), "CAST_OVERFLOW"),
    ("cast(d as int)", Seq(double(Double.NaN)), "CAST_OVERFLOW"))

  cases.foreach { case (expr, operands, condition) =>
    test(s"lỗi ném lại giống Spark: $expr") {
      withSQLConf(sparkOnly: _*) {
        val expected = outcomeOf(spark.sql(s"select $expr as c from t").collect())
        val original = shipped(expr)
        val actual = outcomeOf(ErrorReplay.raise(original, operands))
        assert(actual == expected)
        assert(actual.asInstanceOf[Failure].condition.startsWith(condition))
      }
    }
  }

  test("decimal âm và chuỗi không hợp lệ UTF-8 giữ nguyên giá trị") {
    val decimal = ProtoLiteral.newBuilder().setBytes(ByteString.copyFrom(Array[Byte](-1))).build()
    assert(ErrorReplay.toCatalyst(decimal, DecimalType(5, 2)) == Decimal("-0.01"))
    val bytes = Array[Byte](-1, 0, -61)
    val string = ProtoLiteral.newBuilder().setBytes(ByteString.copyFrom(bytes)).build()
    val value = ErrorReplay.toCatalyst(string, StringType)
    assert(value.asInstanceOf[org.apache.spark.unsafe.types.UTF8String].getBytes.toSeq
      == bytes.toSeq)
  }

  test("Rust báo lỗi ở giá trị mà Spark tính được thì báo lỗi nội bộ") {
    withSQLConf(sparkOnly: _*) {
      val e = intercept[SparkException] {
        ErrorReplay.raise(shipped("i % zero"), Seq(integral(7), integral(2)))
      }
      assert(e.getCondition == "INTERNAL_ERROR")
      assert(e.getMessage.contains("nhưng Spark tính ra 1"))
    }
  }
}
