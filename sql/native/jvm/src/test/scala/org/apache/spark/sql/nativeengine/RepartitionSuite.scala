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

/** Chia xoay vòng khi sortBeforeRepartition bật. */
class RepartitionSuite extends NativeEngineTestBase {

  private val data =
    """select id, cast(id % 7 as string) s,
      |  case id % 5 when 0 then -0.0d when 1 then 0.0d when 2 then double('NaN') end d,
      |  map('k', id % 3) m, array(id % 2, null) a
      |from range(0, 1000, 1, 1)""".stripMargin

  /** Nội dung từng partition sau khi chia, không xét thứ tự trong partition. */
  private def partitions(table: String, engine: Boolean): Seq[Seq[String]] =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      spark.sql(s"select * from $table where id >= 0").repartition(4).rdd
        .glom().collect().toSeq.map(_.toSeq.map(_.toString).sorted)
    }

  test("số dòng mỗi partition như Spark và không phụ thuộc thứ tự dòng vào") {
    withTempView("thuan", "nguoc") {
      createData("thuan", data, partitions = 1)
      createData("nguoc", s"select * from ($data) order by id desc", partitions = 1)
      val native = partitions("thuan", engine = true)
      assert(native.map(_.size) == partitions("thuan", engine = false).map(_.size))
      assert(native == partitions("nguoc", engine = true))
      assert(native.flatten.sorted == partitions("thuan", engine = false).flatten.sorted)
    }
  }

  test("shuffle xoay vòng chạy bằng Rust") {
    withTempView("thuan") {
      createData("thuan", data)
      val plan = checkNative("select /*+ repartition(4) */ * from thuan where id >= 0")
      assert(collect(plan) { case e: NativeShuffleExchangeExec => e }.nonEmpty)
    }
  }
}
