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

import org.apache.spark.sql.catalyst.TableIdentifier

/** Ghi bảng có bucket: tên file, bucket của từng dòng và thứ tự trong file phải như Spark. */
class BucketWriteSuite extends WriteComparison {

  private val Columns = "(k int, s string, v bigint, p int) using parquet"

  private def createSource(): Unit = createData("nguon",
    """select case when id % 11 = 0 then null else cast(id % 37 as int) end as k
      |  , case when id % 13 = 0 then null else concat('s', id % 17) end as s
      |  , id as v
      |  , cast(id % 3 as int) as p
      |from range(0, 2000)""".stripMargin)

  private def location(table: String): File =
    new File(spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location)

  /** Ghi cùng dữ liệu vào hai bảng cùng định nghĩa, một bằng Spark, một bằng engine. */
  private def checkBucket(layout: String, confs: (String, String)*): Unit = {
    createSource()
    withSQLConf(confs: _*) {
      withTable("dung", "thu") {
        sql(s"create table dung $Columns $layout")
        sql(s"create table thu $Columns $layout")
        withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
          sql("insert into dung select * from nguon")
        }
        assertNativeWrite(writeNodes(sql("insert into thu select * from nguon")))
        assert(filesOf(location("thu")) == filesOf(location("dung")))
      }
    }
  }

  test("chỉ có bucket, sắp trong bucket") {
    checkBucket("clustered by (k) sorted by (s, v) into 8 buckets")
  }

  test("bucket theo nhiều cột") {
    checkBucket("clustered by (s, k) sorted by (v) into 5 buckets")
  }

  test("bucket cùng partition") {
    checkBucket("partitioned by (p) clustered by (k) sorted by (v) into 4 buckets")
  }

  test("bucket với maxRecordsPerFile") {
    checkBucket(
      "partitioned by (p) clustered by (k) sorted by (v) into 3 buckets",
      "spark.sql.files.maxRecordsPerFile" -> "100")
  }

  test("không có dòng nào") {
    withTable("thu") {
      sql(s"create table thu $Columns clustered by (k) into 4 buckets")
      createSource()
      sql("insert into thu select * from nguon where v < 0")
      assert(filesOf(location("thu")).isEmpty)
    }
  }
}
