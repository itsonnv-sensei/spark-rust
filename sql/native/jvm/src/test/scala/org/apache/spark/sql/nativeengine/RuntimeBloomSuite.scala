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

import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, Expression}
import org.apache.spark.sql.catalyst.expressions.ExpressionInfo
import org.apache.spark.sql.catalyst.expressions.aggregate.BloomFilterAggregate
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.internal.SQLConf

class RuntimeBloomSuite extends NativeEngineTestBase {

  private def functionId(name: String): FunctionIdentifier = FunctionIdentifier(
    name, Some(CatalogManager.SESSION_NAMESPACE), Some(CatalogManager.SYSTEM_CATALOG_NAME))

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sessionState.functionRegistry.registerFunction(
      functionId("bloom_filter_agg"),
      new ExpressionInfo(classOf[BloomFilterAggregate].getName, "bloom_filter_agg"),
      (children: Seq[Expression]) =>
        new BloomFilterAggregate(children.head, children(1), children(2)))
    spark.sessionState.functionRegistry.registerFunction(
      functionId("might_contain"),
      new ExpressionInfo(classOf[BloomFilterMightContain].getName, "might_contain"),
      (children: Seq[Expression]) => BloomFilterMightContain(children.head, children(1)))
  }

  override def afterAll(): Unit = {
    spark.sessionState.functionRegistry.dropFunction(functionId("bloom_filter_agg"))
    spark.sessionState.functionRegistry.dropFunction(functionId("might_contain"))
    super.afterAll()
  }

  private def createRows(): Unit = createData("bloom_rows",
    """select id, cast(id % 5 as int) g,
      |  if(id % 7 = 0, null, id * 31) k,
      |  if(id % 11 = 0, null, concat('khoá ', id)) s
      |from range(500)""".stripMargin)

  private def versions(f: => Unit): Unit = Seq("2", "3").foreach { version =>
    withSQLConf(SQLConf.LEGACY_BLOOM_FILTER_AGGREGATE_VERSION.key -> version)(f)
  }

  test("vùng đệm và kết quả giống từng byte ở mọi phiên bản") {
    createRows()
    // Khi bật ANSI, CAST về kiểu nhỏ hơn có thể báo lỗi nên engine để Spark gộp
    val legacy = "spark.sql.ansi.enabled" -> "false"
    versions {
      Seq("k", "g", "cast(g as tinyint)", "cast(id as smallint)", "s").foreach { column =>
        checkNative(s"select bloom_filter_agg($column, 100L, 1027L) from bloom_rows", legacy)
        checkNative(
          s"select g, bloom_filter_agg($column, 100L, 1024L) from bloom_rows group by g", legacy)
      }
    }
  }

  test("không có giá trị nào thì null") {
    createRows()
    checkNative("select bloom_filter_agg(k, 10L, 64L) from bloom_rows where id < 0")
    checkNative("select g, bloom_filter_agg(cast(null as bigint), 10L, 64L) " +
      "from bloom_rows group by g")
  }

  test("might_contain với bộ lọc từ subquery") {
    createRows()
    versions {
      checkNative(
        """select id, might_contain(
          |  (select bloom_filter_agg(xxhash64(k), 100L, 2048L) from bloom_rows where id < 100),
          |  xxhash64(k)) from bloom_rows""".stripMargin)
      checkNative(
        """select id from bloom_rows where might_contain(
          |  (select bloom_filter_agg(k, 100L, 2048L) from bloom_rows where id < 100), k)
          |""".stripMargin)
    }
  }

  test("bộ lọc null và bộ lọc lớn") {
    createRows()
    checkNative(
      """select might_contain(
        |  (select bloom_filter_agg(k, 10L, 64L) from bloom_rows where id < 0), k)
        |from bloom_rows""".stripMargin)
    checkNative(
      """select id, might_contain(
        |  (select bloom_filter_agg(k, 1000000L, 8388608L) from bloom_rows), k)
        |from bloom_rows""".stripMargin)
  }
}
