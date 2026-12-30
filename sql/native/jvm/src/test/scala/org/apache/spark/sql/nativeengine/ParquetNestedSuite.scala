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

import org.apache.spark.sql.internal.SQLConf

/** Rust đọc cột ARRAY, MAP, STRUCT của file Parquet. */
class ParquetNestedSuite extends ParquetTestBase {

  // Mỗi cột có giá trị null, rỗng, phần tử null và nhiều tầng lồng nhau
  private val columns = Seq(
    "id",
    """if(id % 5 = 0, null, named_struct(
      |  'a', if(id % 7 = 0, null, id),
      |  'b', if(id % 7 = 0, null, concat('v', cast(id as string))),
      |  'c', if(id % 7 = 0, null, cast(id % 3 as int)))) as s""".stripMargin,
    """case when id % 6 = 0 then null when id % 6 = 1 then array()
      |  when id % 6 = 2 then array(null)
      |  else array(cast(id as int), null, cast(id % 4 as int)) end as a""".stripMargin,
    """if(id % 8 = 0, null, if(id % 8 = 1, map(),
      |  map(concat('k', cast(id % 10 as string)), if(id % 3 = 0, null, id), 'z', id * 2))) as m
      |""".stripMargin,
    "array(id, id + 1) as nn",
    "array(array(id), array(id + 1, id + 2)) as aa",
    """array(named_struct('p', array(if(id % 4 = 0, null,
      |  map(id, array(cast(id as string), null)))), 'q', id)) as deep""".stripMargin,
    """named_struct('d', date_add(date'2020-01-01', cast(id as int)),
      |  't', timestamp_seconds(id * 3600), 'dec', cast(id as decimal(38, 5)),
      |  'f', if(id % 9 = 0, double('NaN'), -0.0d), 'bin', cast(cast(id as string) as binary),
      |  'sh', cast(id as smallint), 'bo', id % 2 = 0) as r""".stripMargin)

  private val queries = Seq(
    "select * from t",
    "select id, s, s is null, s.a is null from t",
    "select id, s.c, s.a from t",
    "select id, s.b from t where s is not null",
    "select id, a, a is null, size(a), get(a, 0) from t",
    "select id, m, m['z'], size(m) from t",
    "select id, nn, aa from t",
    "select id, deep, get(deep, 0).q from t",
    "select r.d, r.dec, r.t from t where id % 4 = 1",
    "select id from t where a is not null and id > 500")

  private val smallBlocks = Map("parquet.block.size" -> "1024", "parquet.page.size" -> "256")

  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"

  private val smallSplits = Seq(
    SQLConf.FILES_MAX_PARTITION_BYTES.key -> "2000",
    SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0")

  private def withData(options: Map[String, String], confs: (String, String)*)(
      check: => Unit): Unit =
    withTempPath { path =>
      withSQLConf(confs: _*) {
        writeParquet(spark.range(0, 600, 1, 1).selectExpr(columns: _*), path, options)
      }
      readView(path)(check)
    }

  private def readView(path: File, schema: String = null)(check: => Unit): Unit =
    withTempView("t") {
      val reader = if (schema == null) spark.read else spark.read.schema(schema)
      reader.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
      check
    }

  private def checkAll(confs: (String, String)*): Unit =
    queries.foreach(query => checkReadByRust(query, confs: _*))

  Seq("v1", "v2").foreach { version =>
    Seq("true", "false").foreach { dictionary =>
      test(s"cột lồng nhau, trang $version, từ điển $dictionary, nhiều row group") {
        val options = smallBlocks ++ Map(
          "parquet.writer.version" -> version,
          "parquet.enable.dictionary" -> dictionary)
        withData(options) {
          checkAll()
          checkAll(smallBatch)
        }
      }
    }
  }

  test("file bị cắt thành nhiều đoạn không trùng không sót dòng") {
    withData(smallBlocks) {
      checkAll(smallSplits: _*)
    }
  }

  test("file ghi theo định dạng cũ của Spark") {
    withData(smallBlocks, SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "true") {
      checkAll()
    }
  }

  test("thời điểm ghi bằng TIMESTAMP_MICROS trong STRUCT") {
    val output = SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS"
    withData(Map.empty[String, String], output) {
      checkReadByRust("select id, r from t")
    }
  }

  // Spark ghi phần tử MAP không null thành trường lặp mang chú thích MAP, Rust không nhận dạng này
  test("mảng MAP không null dạng cũ do Spark đọc") {
    withTempPath { path =>
      withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "true") {
        writeParquet(
          spark.range(0, 20, 1, 1).selectExpr("id", "array(map('k', id)) as am"), path)
      }
      readView(path) {
        checkFiles("select id + 1, am from t", 0, 1)()
      }
    }
  }

  test("thứ tự trường của STRUCT khác nhau giữa các file") {
    withTempPath { path =>
      writeParquet(spark.range(0, 10, 1, 1).selectExpr(
        "id", "named_struct('x', id, 'y', cast(id as string)) as s"), path)
      writeParquet(spark.range(10, 30, 1, 1).selectExpr(
        "id", "named_struct('y', cast(id as string), 'x', id) as s"), path)
      readView(path, "id bigint, s struct<x: bigint, y: string>") {
        checkFiles("select id, s from t", 2, 0)()
        checkFiles("select id, s.y from t", 2, 0)()
      }
    }
  }

  test("file thiếu trường con thì trường đó là null") {
    withTempPath { path =>
      writeParquet(
        spark.range(0, 10, 1, 1).selectExpr("id", "named_struct('x', id) as s"), path)
      writeParquet(spark.range(10, 30, 1, 1).selectExpr(
        "id", "named_struct('x', id, 'y', id + 1) as s"), path)
      readView(path, "id bigint, s struct<x: bigint, y: bigint>") {
        checkFiles("select id, s from t", 2, 0)()
        checkFiles("select id, s.x from t", 2, 0)()
      }
    }
  }

  Seq("false", "true").foreach { caseSensitive =>
    test(s"tên trường con khác hoa thường, caseSensitive=$caseSensitive") {
      withTempPath { path =>
        writeParquet(spark.range(0, 20, 1, 1).selectExpr(
          "id", "named_struct('Ma', id, 'TÊN', cast(id as string)) as s"), path)
        readView(path, "id bigint, s struct<ma: bigint, `tên`: string>") {
          val conf = SQLConf.CASE_SENSITIVE.key -> caseSensitive
          val rust = if (caseSensitive == "true") 0 else 1
          checkFiles("select id + 1, s from t", rust, 1 - rust)(conf)
        }
      }
    }
  }
}
