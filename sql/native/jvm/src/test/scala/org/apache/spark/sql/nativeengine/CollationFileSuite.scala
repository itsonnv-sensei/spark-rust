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

import scala.util.Try

/** Đọc và ghi file có chuỗi collation. Engine chỉ chép byte nên mọi collation đều nhận. */
class CollationFileSuite extends FileRoundTripTestBase {

  private val Flat =
    """select id
      |  , case when id % 7 = 0 then null
      |         else concat(if(id % 2 = 0, 'K', 'k'), id % 40) end collate UTF8_LCASE as l
      |  , concat(if(id % 3 = 0, 'É', 'é'), id % 11) collate UNICODE_CI as u
      |from range(0, 400)""".stripMargin

  private val Nested =
    s"""select *
       |  , array(concat('a', id) collate UNICODE, null) as a
       |  , named_struct('x', concat('S', id) collate UTF8_LCASE) as s
       |  , map('k', concat('M', id) collate UNICODE_CI) as m
       |from ($Flat)""".stripMargin

  /** Ghi bằng Spark rồi đặt tên view `t`. Parquet tự suy collation từ metadata của file. */
  private def withFiles(format: String)(body: => Unit): Unit = withTempPath { dir =>
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.table("source").write.format(format).save(dir.getCanonicalPath)
    }
    val reader = spark.read.format(format)
    val typed = if (format == "parquet") reader else reader.schema(spark.table("source").schema)
    withTempView("t") {
      typed.load(dir.getCanonicalPath).createOrReplaceTempView("t")
      body
    }
  }

  test("ghi Parquet giống Spark, gồm metadata collation") {
    createData("source", Nested)
    checkWrite("select * from source", "parquet") { (expected, actual) =>
      sameFileRows("parquet")(expected, actual)
      assert(parquetFooters(actual) == parquetFooters(expected))
    }
  }

  test("ghi ORC, JSON, CSV giống Spark") {
    createData("source", Nested)
    checkWrite("select * from source", "orc")(sameFileRows("orc"))
    checkWrite("select * from source", "json")(sameFileRows("text"))
    checkWrite("select id, l, u from source", "csv")(sameFileRows("text"))
  }

  test("đọc Parquet, JSON, CSV bằng Rust") {
    createData("source", Nested)
    withFiles("parquet") {
      checkReadByRust("select * from t")
      checkReadByRust("select s, a, id from t where id > 100")
    }
    withFiles("json") {
      checkNative("select * from t")
    }
    createData("source", Flat)
    withFiles("csv") {
      checkNative("select * from t")
    }
  }

  test("đọc ORC theo đúng khả năng của Spark") {
    createData("source", Flat)
    withFiles("orc") {
      // Thư viện ORC có thể không hiểu lược đồ có collation, khi đó Spark cũng không đọc được
      val sparkReads = Try(withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql("select * from t").collect()
      }).isSuccess
      if (sparkReads) {
        checkNative("select * from t")
      }
    }
  }

  test("không dùng cột collation để bỏ row group") {
    withTempPath { dir =>
      // So byte thì mọi giá trị đều nhỏ hơn 'k01500' nên bỏ row group sẽ mất dòng
      writeParquet(spark.sql(
        "select concat('K', lpad(id, 5, '0')) collate UTF8_LCASE as s from range(0, 2000, 1, 1)"),
        dir, Map("parquet.block.size" -> "1024"))
      withTempView("t") {
        spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
        val (_, plan) = compare("select * from t where s = 'k01500'", Nil)
        assert(parquetMetric(plan, "nativeFiles") > 0, plan)
        assert(parquetMetric(plan, "skippedRowGroups") == 0, plan)
      }
    }
  }

  test("cột phân vùng có collation thì Spark đọc") {
    withTempPath { dir =>
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql("select id, concat('P', id % 3) as p from range(30)")
          .write.partitionBy("p").parquet(dir.getCanonicalPath)
      }
      withTempView("t") {
        spark.read.schema("id bigint, p string collate UTF8_LCASE")
          .parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
        checkFallback("select * from t", FallbackReason.COLLATION)
      }
    }
  }
}
