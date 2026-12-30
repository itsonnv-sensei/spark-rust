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

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.SparkPlan

/**
 * Phần dùng chung của các test đọc Parquet.
 *
 * File Rust không đọc được thì Spark đọc thay, nên mỗi test phải kiểm tra bên nào đã đọc bằng
 * [[checkReadByRust]] hoặc [[checkFiles]].
 */
trait ParquetTestBase extends NativeEngineTestBase {

  /** Mọi file đều do Rust đọc. */
  protected def checkReadByRust(query: String, confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    assert(parquetMetric(plan, "nativeFiles") > 0 && parquetMetric(plan, "sparkFiles") == 0,
      s"${readBy(plan)}\nCâu truy vấn: $query\nKế hoạch:\n$plan")
    plan
  }

  /** Đúng số file mỗi bên đọc. File bị chia làm nhiều đoạn thì mỗi đoạn tính là một. */
  protected def checkFiles(query: String, native: Long, spark: Long)(
      confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    assert((parquetMetric(plan, "nativeFiles"), parquetMetric(plan, "sparkFiles")) ==
      ((native, spark)), s"${readBy(plan)}\nCâu truy vấn: $query\nKế hoạch:\n$plan")
    plan
  }

  /** Tổng của một số đo trên mọi đoạn Rust. Đoạn không đọc Parquet thì không có số đo này. */
  protected def parquetMetric(plan: SparkPlan, name: String): Long =
    nativePlans(plan).flatMap(_.metrics.get(name)).map(_.value).sum

  /** Ghi Parquet bằng Spark, để dữ liệu thử không phụ thuộc engine. */
  protected def writeParquet(
      data: => DataFrame, dir: File, options: Map[String, String] = Map.empty): Unit =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      data.write.mode("append").options(options).parquet(dir.getCanonicalPath)
    }

  private def readBy(plan: SparkPlan): String =
    s"Rust đọc ${parquetMetric(plan, "nativeFiles")} file, " +
      s"Spark đọc ${parquetMetric(plan, "sparkFiles")} file."
}
