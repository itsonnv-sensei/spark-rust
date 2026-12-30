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
import org.apache.spark.sql.catalyst.expressions.{Add, BoundReference, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.ScalaUDF
import org.apache.spark.sql.types._

/** Vòng lặp sinh mã phải cho cùng kết quả với cách tính theo từng dòng và với Spark. */
class HostLoopSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key, "true")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    createData("t",
      "select cast(id as int) as id, if(id % 7 = 3, null, id % 2 = 0) as bo, " +
        "if(id % 5 = 1, null, cast(id % 100 as tinyint)) as ti, " +
        "if(id % 6 = 1, null, cast(id as smallint)) as sm, if(id % 8 = 1, null, id) as bi, " +
        "case id % 9 when 0 then null when 1 then float('nan') when 2 then -0.0F " +
        "else cast(id / 3 as float) end as fl, if(id % 10 = 4, null, id * 1.5D) as do, " +
        "if(id % 11 = 0, null, cast(id * 1.25BD as decimal(12, 2))) as de, " +
        "if(id % 12 = 0, null, cast(id as decimal(30, 5))) as big, " +
        "case id % 13 when 0 then null when 1 then '' else concat('chữ ', id) end as st, " +
        "if(id % 14 = 0, null, cast(concat('é', id) as binary)) as bn, " +
        "if(id % 15 = 0, null, date_add(date'2020-01-31', cast(id as int))) as da, " +
        "if(id % 16 = 0, null, timestamp_micros(id * 1000003)) as ts, " +
        "if(id % 17 = 0, null, array(id, null)) as ar from range(0, 3000)")
  }

  /** Mỗi kiểu một hàm trả nguyên giá trị, null ở vài dòng. */
  private def registerSame(): Unit = {
    spark.udf.register("same_bo", (x: java.lang.Boolean) => x)
    spark.udf.register("same_ti", (x: java.lang.Byte) => x)
    spark.udf.register("same_sm", (x: java.lang.Short) => x)
    spark.udf.register("same_id", (x: java.lang.Integer) => x)
    spark.udf.register("same_bi", (x: java.lang.Long) => x)
    spark.udf.register("same_fl", (x: java.lang.Float) => x)
    spark.udf.register("same_do", (x: java.lang.Double) => x)
    spark.udf.register("same_de", (x: java.math.BigDecimal) => x)
    spark.udf.register("same_st", (x: String) => x)
    spark.udf.register("same_bn", (x: Array[Byte]) => x)
    spark.udf.register("same_da", (x: java.time.LocalDate) => x)
    spark.udf.register("same_ts", (x: java.time.Instant) => x)
  }

  private val columns =
    Seq("bo", "ti", "sm", "id", "bi", "fl", "do", "de", "st", "bn", "da", "ts")

  test("mọi kiểu nguyên thuỷ, chuỗi và DECIMAL đi qua hàm người dùng") {
    registerSame()
    val calls = columns.map(c => s"same_$c($c) as $c")
    checkNative(s"select id as k, ${calls.mkString(", ")}, same_de(big) as big from t")
    Seq("NO_CODEGEN", "CODEGEN_ONLY").foreach { mode =>
      checkNative(s"select id as k, ${calls.mkString(", ")} from t",
        "spark.sql.codegen.factoryMode" -> mode)
    }
  }

  test("nhiều cột vào, null ở giữa và biểu thức dùng lại") {
    spark.udf.register("join_all", (a: java.lang.Integer, b: String, c: java.lang.Double,
        d: Seq[java.lang.Long]) => if (a % 3 == 0) null else s"$a|$b|$c|$d")
    checkNative("select id, join_all(id, st, do, ar) from t")
    checkNative("select id, concat(join_all(id, st, do, ar), '-', join_all(id, st, do, ar)) from t")
    withSQLConf("spark.sql.subexpressionElimination.enabled" -> "false") {
      checkNative("select id, concat(join_all(id, st, do, ar), join_all(id, st, do, ar)) from t")
    }
  }

  test("lỗi giữa lô vẫn thuộc về đúng dòng và các lô sau vẫn tính được") {
    spark.udf.register("fail_text", new HostLoopSuite.FailsAt("chữ 1700"))
    checkNativeFails("select fail_text(st) from t", "FAILED_EXECUTE_UDF")
    checkNative("select id, fail_text(st) from t where id <> 1700")
    checkNative("select id, if(st = 'chữ 1700', 'x', fail_text(st)) from t")
  }

  test("mã quá dài hoặc biểu thức cần cả dòng thì tính theo từng dòng") {
    val input = BoundReference(0, IntegerType, nullable = true)
    val add = ScalaUDF((x: Int) => x + 1, IntegerType, Seq(input))
    val writer = classOf[IntColumnWriter]
    def compiles(body: Expression): Boolean =
      HostLoopCompiler.create(body, Seq(IntegerType), writer).isDefined
    assert(compiles(add))
    // Cây cân bằng nên không tràn stack, các hằng khác nhau nên không có nhánh dùng chung
    def sum(from: Int, count: Int): Expression =
      if (count == 1) Add(input, Literal(from))
      else Add(sum(from, count / 2), sum(from + count / 2, count / 2))
    assert(!compiles(sum(0, 2048)))
    withSQLConf("spark.sql.codegen.factoryMode" -> "NO_CODEGEN") {
      assert(!compiles(add))
    }
    spark.udf.register("twice", (x: Int) => x * 2)
    checkNative("select id, twice(aggregate(array(id, 1), 0, (a, x) -> a + twice(x))) from t")
  }
}

private object HostLoopSuite {

  /** Lớp có tên cố định, vì tên của lambda trong thông báo lỗi đổi theo mỗi lần chạy. */
  class FailsAt(text: String) extends (String => String) with Serializable {
    override def apply(value: String): String =
      if (value == text) throw new IllegalArgumentException("dòng hỏng") else value
  }
}
