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

import org.apache.spark.SparkConf
import org.apache.spark.sql.execution.{SparkPlan, TakeOrderedAndProjectExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.serde.NativeTopKExec
import org.apache.spark.util.Utils

/** ORDER BY kèm LIMIT chạy trọn bằng Rust, kể cả bước gộp cuối. */
class TopKSuite extends ParquetTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")

  private var base: File = _

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("t", "select id, cast(id % 7 as int) as g, " +
      "if(id % 11 = 0, null, concat('khoá ', cast(id % 13 as string))) as s " +
      "from range(0, 500, 1, 4)", 4)
    createData("u", "select id from range(0, 50, 1, 1)", 1)
    base = Utils.createTempDir()
    val path = new File(base, "p")
    writeParquet(spark.range(0, 3000, 1, 6).selectExpr("id", "cast(id % 17 as int) as g"), path)
    spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("p")
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  /** TakeOrderedAndProject được thay trọn, top K chạy ở cả đoạn cục bộ lẫn đoạn gộp. */
  private def assertMerged(plan: SparkPlan): Unit = {
    val takes = collectWithSubqueries(plan) { case t: TakeOrderedAndProjectExec => t }
    val merged = collectWithSubqueries(plan) { case n: NativeExec => n }
      .flatMap(_.operators).collect { case top: NativeTopKExec => top.merged }
    assert(takes.isEmpty && merged.contains(true) && merged.contains(false),
      s"Top K chưa chạy trọn bằng Rust:\n$plan")
  }

  /** Lọc ngoài LIMIT để câu có LIMIT không còn ở gốc. */
  private def nested(query: String): String =
    s"select * from ($query) where hash(*) <> 7"

  private def checkMerged(query: String, confs: (String, String)*): Unit =
    assertMerged(checkNative(nested(query), confs: _*))

  /** Bước gộp vẫn của Spark nhưng bên dưới nó có toán tử Rust. */
  private def checkSparkMerge(query: String, confs: (String, String)*): Unit = {
    val plan = checkNative(query, confs: _*)
    val takes = collectWithSubqueries(plan) { case t: TakeOrderedAndProjectExec => t }
    assert(takes.nonEmpty && takes.forall(t => nativePlans(t.child).nonEmpty),
      s"Đáng lẽ Spark gộp: $query\n$plan")
  }

  test("LIMIT, OFFSET và biểu thức trên cột khoá") {
    Seq(
      "select id, s from t where id >= 0 order by s, id limit 20",
      "select id + 1, upper(s) from t where id >= 0 order by s, id limit 20",
      "select id, s from t where id >= 0 order by s desc nulls last, id limit 30 offset 13",
      "select id from t where id >= 0 order by id limit 10000",
      "select id from t where id >= 0 order by id desc limit 1").foreach { query =>
      checkMerged(query)
      checkMerged(query, noAqe)
      checkMerged(query, smallBatch)
    }
  }

  test("dòng trùng khoá giống hệt nhau") {
    checkMerged("select g from t where id >= 0 order by g desc limit 150")
    checkMerged("select g, s from t where id >= 0 order by g, s limit 77 offset 5")
  }

  test("khoá sắp xếp chứa mọi khoá nhóm") {
    checkMerged("select g, count(*), sum(id) from t group by g order by g limit 3")
    checkMerged("select g + 1, sum(id) from t group by g order by g desc limit 4 offset 1")
  }

  test("một partition, kết quả rỗng và OFFSET quá số dòng") {
    checkMerged("select id from u where id >= 0 order by id desc limit 9")
    checkMerged("select id from t where id < 0 order by id limit 5", noAqe)
    checkMerged("select id from t where id >= 0 order by id limit 5 offset 1000", noAqe)
  }

  test("file Parquet, mỗi file chọn K dòng rồi gộp lại") {
    Seq("limit 40", "limit 40 offset 7", "limit 1").foreach { clause =>
      assertMerged(checkReadByRust(nested(s"select id, g from p order by g, id $clause")))
    }
  }

  test("toán tử phía trên nhận kết quả của bước gộp") {
    checkMerged("select count(*), sum(id), max(s) from " +
      "(select id, s from t where id >= 0 order by s, id limit 100)")
  }

  test("biểu thức chỉ được tính trên các dòng còn lại") {
    val query = "select 100 div (id - 5) from (select id from t where id >= 0 order by id)"
    checkMerged(s"$query limit 5", ansi)
    checkNativeFails(nested(s"$query limit 10"), "DIVIDE_BY_ZERO", ansi)
  }

  test("tắt shuffle cột hoặc biểu thức không tất định thì Spark gộp") {
    checkSparkMerge(nested("select id, s from t where id >= 0 order by s, id limit 20"),
      "spark.sql.nativeEngine.shuffle.enabled" -> "false")
    checkSparkMerge(nested("select id, rand(1) from t where id >= 0 order by id limit 5"))
  }

  test("câu ở gốc do driver gộp, không thêm shuffle") {
    checkSparkMerge("select id, s from t where id >= 0 order by s, id limit 20")
  }
}
