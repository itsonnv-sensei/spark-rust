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

/** Đọc và ghi Parquet có cột VARIANT. */
class VariantFileSuite extends FileRoundTripTestBase {

  // Có null của SQL, null của VARIANT, object, mảng và VARIANT lồng trong kiểu phức hợp
  private val Data =
    """select id
      |  , case when id % 7 = 0 then null
      |         when id % 7 = 1 then parse_json('null')
      |         when id % 7 = 2 then parse_json(concat('{"a":', id, ',"b":"chuỗi ', id, '"}'))
      |         else parse_json(concat('[', id, ',1.5,true,null]')) end as v
      |  , if(id % 5 = 0, null,
      |       named_struct('x', id, 'v', parse_json(cast(id as string)))) as s
      |  , array(parse_json(cast(id as string)), null) as a
      |  , map('k', parse_json(cast(id as string))) as m
      |from range(0, 500)""".stripMargin

  private val unshredded = SQLConf.VARIANT_WRITE_SHREDDING_ENABLED.key -> "false"

  private val annotate = SQLConf.PARQUET_ANNOTATE_VARIANT_LOGICAL_TYPE.key

  /** Ghi bằng Spark dạng không shred rồi đặt tên view `t`. */
  private def withFiles(annotated: Boolean)(body: => Unit): Unit = withTempPath { dir =>
    withSQLConf(unshredded, annotate -> annotated.toString) {
      writeParquet(spark.sql(Data).coalesce(2), dir)
    }
    readAsView(dir)(body)
  }

  private def readAsView(dir: File)(body: => Unit): Unit = withTempView("t") {
    spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
    body
  }

  test("đọc VARIANT không shred bằng Rust, file có và không có chú thích") {
    Seq(true, false).foreach { annotated =>
      withClue(s"chú thích $annotated: ") {
        withFiles(annotated) {
          val queries = Seq(
            "select * from t",
            "select v, id from t where id % 3 = 0",
            "select s.v, id from t")
          queries.foreach { query =>
            checkReadByRust(query)
            checkReadByRust(query, SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "false")
            checkReadByRust(query, SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "false")
          }
        }
      }
    }
  }

  test("phép trích đẩy vào scan và cột chỉ xét null thì Spark đọc") {
    withFiles(annotated = true) {
      val queries = Seq(
        "select variant_get(v, '$.a', 'int') from t",
        "select id from t where v is not null")
      queries.foreach { query =>
        val (_, plan) = compare(query, Nil)
        assert(fallbacks(plan).exists(_.reason == FallbackReason.FILE_SCAN), plan)
      }
    }
  }

  test("file dạng shred thì Spark đọc") {
    withTempPath { dir =>
      writeParquet(spark.sql(
        "select parse_json(concat('{\"a\":', id, '}')) as v from range(0, 100, 1, 1)"), dir)
      assert(parquetFooters(dir.getCanonicalPath).head._1.contains("typed_value"))
      readAsView(dir) {
        checkFiles("select * from t", native = 0, spark = 1)()
      }
    }
  }

  test("ghi VARIANT giống Spark khi tắt cả shred và chú thích") {
    createData("source", Data)
    withSQLConf(unshredded, annotate -> "false") {
      checkWrite("select * from source", "parquet") { (expected, actual) =>
        sameFileRows("parquet")(expected, actual)
        assert(parquetFooters(actual) == parquetFooters(expected))
      }
    }
  }

  test("VARIANT có shred hoặc chú thích thì Spark ghi") {
    createData("source", Data)
    Seq(Nil, Seq(unshredded)).foreach { confs =>
      withTempPath { dir =>
        withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "true"): _*) {
          val writer = spark.sql("select * from source").write
          assert(!wroteNatively(writer.parquet(dir.getCanonicalPath)))
        }
      }
    }
  }
}
