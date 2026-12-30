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
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.internal.SQLConf

/** Đọc và ghi bảng có cột CHAR, VARCHAR. */
class CharVarcharFileSuite extends FileRoundTripTestBase {

  private val Flat = "id bigint, c char(5), v varchar(8)"

  private val Nested = s"$Flat, s struct<x: char(3), y: varchar(4)>, a array<char(2)>"

  // Có null, chuỗi rỗng, ký tự nhiều byte và khoảng trắng thừa bị cắt khi ghi
  private val FlatRows =
    """select id
      |  , case when id % 7 = 0 then null
      |         when id % 7 = 1 then ''
      |         when id % 7 = 2 then 'ab        '
      |         when id % 7 = 3 then 'é€ '
      |         else cast(id % 1000 as string) end as c
      |  , case when id % 5 = 0 then null
      |         when id % 5 = 1 then 'abc            '
      |         else concat('v', id % 100) end as v
      |from range(0, 300)""".stripMargin

  private val NestedRows =
    s"""select *
       |  , named_struct('x', cast(id % 100 as string), 'y', if(id % 4 = 0, null, 'y'))
       |  , array(cast(id % 10 as string), null, '')
       |from ($FlatRows)""".stripMargin

  private val inScan = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true"

  private def scans(plan: SparkPlan): Seq[FileSourceScanExec] =
    collectWithSubqueries(plan) { case s: FileSourceScanExec => s }

  private def location(table: String): String =
    new File(spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location).getPath

  /** Ghi cùng dữ liệu vào bảng của Spark và bảng của engine rồi so hai bên. */
  private def checkInsert(format: String, columns: String, rows: String): Unit =
    withTable("spark_t", "native_t") {
      Seq("spark_t" -> false, "native_t" -> true).foreach { case (table, engine) =>
        spark.sql(s"create table $table($columns) using $format")
        withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
          val native = wroteNatively(spark.sql(s"insert into $table $rows").collect())
          assert(native == engine, s"Sai bên ghi $format, engine=$engine")
        }
      }
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        checkAnswer(spark.table("native_t"), spark.table("spark_t").collect().toSeq)
        val (expected, actual) = (location("spark_t"), location("native_t"))
        if (format == "parquet") {
          assert(parquetFooters(actual) == parquetFooters(expected))
        } else if (format != "orc") {
          sameFileRows("text")(expected, actual)
        }
      }
    }

  test("ghi CHAR, VARCHAR giống Spark, gồm metadata của file Parquet") {
    checkInsert("parquet", Nested, NestedRows)
    checkInsert("orc", Nested, NestedRows)
    checkInsert("json", Nested, NestedRows)
    checkInsert("csv", Flat, FlatRows)
  }

  test("chuỗi quá dài thì báo lỗi như Spark") {
    createData("source", "select id, if(id = 57, 'abcdefgh', 'ab') as c from range(100)")
    var outcomes = Seq.empty[Outcome]
    Seq(false, true).foreach { engine =>
      withTable("t") {
        spark.sql("create table t(id bigint, c char(5)) using parquet")
        withSQLConf(
          NativeEngineConf.ENABLED.key -> engine.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val native = wroteNatively {
            outcomes :+= outcomeOf(spark.sql("insert into t select * from source").collect().toSeq)
          }
          assert(native == engine)
        }
      }
    }
    assert(outcomes.head.isInstanceOf[Failure], outcomes.head)
    assert(outcomes.last == outcomes.head)
  }

  test("đọc bảng có CHAR, VARCHAR bằng Rust, đệm CHAR như Spark") {
    withTempPath { dir =>
      // Ghi không qua bảng nên file còn chuỗi chưa đệm
      writeParquet(spark.sql(
        """select id, if(id % 6 = 0, null, cast(id % 10 as string)) as c, concat('v', id) as v
          |from range(0, 100)""".stripMargin), dir)
      withTable("t") {
        spark.sql("create table t(id bigint, c char(5), v varchar(8)) " +
          s"using parquet location '${dir.toURI}'")
        val queries = Seq(
          "select * from t",
          "select * from t where c = '3'",
          "select c, id from t where id > 50 and c is not null")
        queries.foreach { query =>
          checkReadByRust(query)
          val plan = checkReadByRust(query, inScan)
          assert(scans(plan).exists(_.normalization.isDefined), plan)
        }
      }
    }
  }

  test("đệm CHAR trong scan với ORC, JSON, CSV") {
    Seq("orc", "json", "csv").foreach { format =>
      withClue(s"$format: ") {
        withTable("t") {
          withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
            spark.sql(s"create table t($Flat) using $format")
            spark.sql(s"insert into t $FlatRows")
          }
          val plan = checkNative("select * from t", inScan)
          assert(scans(plan).exists(_.normalization.isDefined), plan)
        }
      }
    }
  }

  test("đệm CHAR lồng trong kiểu phức hợp lúc đọc thì Spark đọc") {
    withTable("t") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql(s"create table t($Nested) using parquet")
        spark.sql(s"insert into t $NestedRows")
      }
      val (_, plan) = compare("select * from t", Seq(inScan))
      assert(fallbacks(plan).exists(_.reason == FallbackReason.FILE_SCAN), plan)
    }
  }
}
