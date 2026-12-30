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

import java.io.File

import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SparkPlan, UnionExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Subquery trả một giá trị và UNION ALL của các đoạn chạy bằng Rust. */
class SubquerySuite extends ParquetTestBase {

  private var base: File = _

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val modes = Seq(Seq(ansi), Seq(legacy, noAqe), Seq(ansi, noCodegen))

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()
    writeParquet(spark.range(0, 2000, 1, 3).selectExpr("id", "cast(id % 13 as int) as g",
      "if(id % 11 = 0, null, id * 0.5D) as d", "cast(id * 1.25 as decimal(18,2)) as m",
      "concat('khoá ', cast(id % 29 as string)) as s", "encode(cast(id as string), 'utf-8') as b",
      "date_add(date'2020-01-01', cast(id % 400 as int)) as dt",
      "timestamp_seconds(id * 3601) as ts"), base)
    spark.read.parquet(base.getCanonicalPath).createOrReplaceTempView("t")
  }

  override def afterAll(): Unit = {
    try {
      spark.catalog.dropTempView("t")
      Utils.deleteRecursively(base)
    } finally super.afterAll()
  }

  /** Mọi Project và Filter, kể cả trong subquery, phải chạy bằng Rust. */
  private def checkAll(query: String): Unit = modes.foreach { confs =>
    withClue(s"$confs: ") {
      val plan = checkNative(query, confs: _*)
      val left = collectWithSubqueries(plan) {
        case f: FilterExec => f
        case p: ProjectExec => p
      }
      assert(left.isEmpty, s"Còn toán tử chạy bằng Spark: $left\n$plan")
    }
  }

  test("so với một giá trị của subquery") {
    checkAll("select id, d from t where d > (select avg(d) from t)")
    checkAll("select id from t where id = (select max(id) from t where g = 3)")
    checkAll("select g, sum(m) from t group by g having sum(m) > (select avg(m) * 150 from t)")
  }

  test("subquery trong SELECT, CASE và phép nối") {
    checkAll("select id, (select max(id) from t) - id as x from t where id < 50")
    checkAll("select id, case when id < (select avg(id) from t) then 'dưới' " +
      "else (select min(s) from t) end as x from t")
    checkAll("select a.id, b.d from t a join t b on a.id = b.id " +
      "and a.d + b.d < (select max(d) from t)")
  }

  Seq("g", "d", "m", "s", "b", "dt", "ts", "g = 1").foreach { value =>
    test(s"kiểu của kết quả: $value") {
      checkAll(s"select id, (select $value from t where id = 1234) as x from t where id < 5")
      checkAll(s"select id from t where ($value) >= (select $value from t where id = 77)")
    }
  }

  test("nhiều subquery Spark gộp thành một") {
    // Spark gói kết quả của các subquery vào một STRUCT
    checkAll("select id, (select min(d) from t) as a, (select max(m) from t) as b, " +
      "(select count(*) from t) as c from t where id < (select avg(id) from t)")
  }

  test("subquery rỗng trả null") {
    checkAll("select id, (select id from t where id < 0) as x from t where id < 10")
    checkAll("select id from t where id > (select id from t where id < 0)")
    checkAll("select id from t where (select max(d) from t where id < 0) is null and id < 9")
  }

  test("subquery lồng nhau và tương quan") {
    checkAll("select id from t where id > (select avg(id) from t where d < " +
      "(select avg(d) from t))")
    checkAll("select id from t a where d > (select avg(d) from t b where a.g = b.g)")
  }

  test("subquery trả nhiều dòng thì báo lỗi") {
    modes.foreach { confs =>
      val (outcome, _) = compare("select id from t where id = (select id from t)", confs)
      assert(outcome.isInstanceOf[Failure], outcome)
    }
  }

  test("lỗi của phép tính dùng giá trị subquery") {
    modes.filter(_.contains(ansi)).foreach { confs =>
      checkNativeFails("select id div (select g from t where id = 13) as x from t",
        "DIVIDE_BY_ZERO", confs: _*)
      checkNativeFails("select cast((select max(s) from t) as int) + id as x from t",
        "CAST_INVALID_INPUT", confs: _*)
    }
  }

  test("giá trị subquery giúp bỏ qua row group") {
    val plan = checkNative("select id, s from t where id >= (select max(id) from t)", noAqe)
    assert(parquetMetric(plan, "skippedRowGroups") > 0, plan)
  }

  private def checkUnion(query: String, confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    val unions = collectWithSubqueries(plan) { case u: UnionExec => u }
    assert(unions.nonEmpty && unions.forall(BatchToArrowReader.producesArrow),
      s"UNION không chuyển thẳng dạng cột:\n$plan")
    plan
  }

  test("UNION ALL chuyển thẳng dạng cột") {
    modes.foreach { confs =>
      checkUnion("select g, count(*), sum(d) from (select g, d from t where id < 700 " +
        "union all select g + 1, d * 2 from t where id > 900) group by g", confs: _*)
      checkUnion("select x, count(*) from (select s as x from t where g = 1 " +
        "union all select cast(dt as string) from t where g = 2 " +
        "union all select 'cố định' from t where g = 3) group by x", confs: _*)
    }
    // Hai nhánh khác tính nullable
    checkUnion("select a, sum(b) from (select id as a, d as b from t where id < 9 " +
      "union all select g, 1.0D from t where id > 1990) group by a")
  }

  test("UNION bỏ trùng") {
    modes.foreach { confs =>
      checkNative("select g, s from t where id < 300 union select g, s from t where id > 100",
        confs: _*)
    }
  }
}
