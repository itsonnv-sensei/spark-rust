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

/** Cột _metadata hằng theo file khi engine tự đọc Parquet. */
class MetadataColumnSuite extends NativeEngineTestBase {

  /** Bảng có cột phân vùng và tên file chứa dấu cách, ghi bằng Spark. */
  private def withFiles(f: String => Unit): Unit = withTempPath { dir =>
    val path = new java.io.File(dir, "có dấu cách").getCanonicalPath
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.range(0, 3000, 1, 3)
        .selectExpr("id", "id % 3 as p", "cast(id as string) as file_name")
        .write.partitionBy("p").parquet(path)
    }
    f(s"parquet.`$path`")
  }

  private val AllColumns =
    """_metadata.file_path, _metadata.file_name, _metadata.file_size,
      |_metadata.file_block_start, _metadata.file_block_length,
      |_metadata.file_modification_time""".stripMargin

  test("mọi cột hằng cùng cột dữ liệu và cột phân vùng") {
    withFiles { table =>
      checkNative(s"select id, file_name, p, $AllColumns from $table")
    }
  }

  test("chỉ đọc cột metadata") {
    withFiles { table =>
      checkNative(s"select $AllColumns from $table")
    }
  }

  test("file bị chia thành nhiều đoạn") {
    withFiles { table =>
      checkNative(
        s"select id, _metadata.file_block_start, _metadata.file_block_length from $table",
        "spark.sql.files.maxPartitionBytes" -> "2048",
        "spark.sql.files.openCostInBytes" -> "0")
    }
  }

  test("lọc theo cột metadata") {
    withFiles { table =>
      checkNative(
        s"select id from $table where _metadata.file_size > 0 and _metadata.file_name > 'a'")
    }
  }

  test("row_index cùng cột metadata khác, cả khi file bị chia nhỏ") {
    withFiles { table =>
      val query = s"select id, _metadata.row_index, _metadata.file_name from $table"
      checkNative(query)
      checkNative(query, "spark.sql.files.maxPartitionBytes" -> "2048",
        "spark.sql.files.openCostInBytes" -> "0")
    }
  }
}
