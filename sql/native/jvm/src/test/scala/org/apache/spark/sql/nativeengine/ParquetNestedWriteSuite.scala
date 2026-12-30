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

import org.apache.spark.sql.internal.SQLConf

/** Ghi ARRAY, MAP, STRUCT lồng nhau. */
class ParquetNestedWriteSuite extends ParquetWriteComparison {

  // Có đủ null ở mọi tầng, mảng và map rỗng, phần tử không cho null
  private def createSource(): Unit = createData("long_nhau",
    """select id as stt
      |  , case when id % 7 = 0 then null
      |         when id % 7 = 1 then array()
      |         when id % 7 = 2 then array(cast(null as bigint), id)
      |         else array(id, id + 1, id + 2) end as a
      |  , array(id, id * 2) as a_khong_null
      |  , case when id % 5 = 0 then null
      |         when id % 5 = 1 then map()
      |         else map(concat('k', id), if(id % 2 = 0, null, id), 'z', 1L) end as m
      |  , map(cast(id as int), concat('v', id)) as m_khong_null
      |  , case when id % 4 = 0 then null
      |         else named_struct('x', if(id % 3 = 0, null, id), 'y', 'chữ', 'z'
      |           , cast(id as decimal(30, 5))) end as s
      |  , array(array(id), array(), if(id % 2 = 0, null, array(id, null))) as aa
      |  , array(named_struct('d', date_add(date'2020-01-01', cast(id as int))
      |      , 't', timestamp'2020-01-01 00:00:00' + make_dt_interval(0, 0, 0, id))) as ast
      |  , named_struct('mang', array(cast(id as float), cast('NaN' as float))
      |      , 'ban_do', map('a', array(named_struct('n', id)))) as sau
      |  , named_struct('f', if(id % 2 = 0, cast('NaN' as double), cast(id as double))) as nan
      |  , array(array(id, id)) as aa_khong_null
      |from range(0, 500)""".stripMargin)

  // Đọc từ file thì mọi tầng đều cho null nên dựng thêm cột không cho null lúc ghi
  private val AllRows =
    """select *
      |  , array(coalesce(stt, 0L)) as x
      |  , map(coalesce(stt, 0L), coalesce(stt, 0L)) as y
      |  , array(array(coalesce(stt, 0L))) as z
      |  , struct(1 as mot) as w
      |from long_nhau
      |where stt >= 0""".stripMargin

  test("dạng chuẩn và dạng cũ") {
    createSource()
    Seq("false", "true").foreach { legacy =>
      withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacy) {
        withClue(s"legacy $legacy: ") {
          checkWrite(AllRows)
        }
      }
    }
  }

  test("kiểu timestamp, page nhỏ và nhiều row group") {
    createSource()
    Seq("INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS").foreach { timestamp =>
      withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> timestamp) {
        withClue(s"timestamp $timestamp: ") {
          checkWrite(AllRows, options = Map(
            "maxRecordsPerFile" -> "64",
            "parquet.page.size" -> "128",
            "parquet.enable.dictionary" -> "false"))
        }
      }
    }
  }

  test("lồng nhau cùng cột partition") {
    createSource()
    checkWrite("select stt, a, m, s, cast(stt % 3 as int) as p from long_nhau", Seq("p"))
  }

  test("ngày cổ nằm trong mảng báo lỗi như Spark") {
    createData("co", """select id as stt
      |  , array(date_add(date'1000-01-01', cast(id as int))) as ngay
      |from range(0, 10)""".stripMargin)
    withSQLConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "EXCEPTION") {
      def write(engine: Boolean): (Seq[org.apache.spark.sql.execution.SparkPlan], Throwable) = {
        var result: (Seq[org.apache.spark.sql.execution.SparkPlan], Throwable) = null
        withTempPath { dir =>
          withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
            val (plans, failure) = capture(
              spark.sql("select * from co where stt = 3").write.parquet(dir.getCanonicalPath))
            result = (plans, failure.get)
          }
        }
        result
      }
      val (_, expected) = write(engine = false)
      val (plans, actual) = write(engine = true)
      assert(nodes(plans).exists(_.isInstanceOf[NativeWriteFilesExec]))
      assert(outcomeOf(throw actual) == outcomeOf(throw expected))
    }
  }
}
