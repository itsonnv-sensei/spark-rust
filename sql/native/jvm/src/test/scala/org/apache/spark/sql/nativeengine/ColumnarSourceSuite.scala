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

import org.apache.spark.sql.execution.{ColumnarToRowExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

/** Bước quét dạng cột của Spark đưa batch thẳng vào engine. */
class ColumnarSourceSuite extends NativeEngineTestBase {

  private val rowCount = 3000

  // Đủ mọi kiểu, có null, NaN, -0.0, chuỗi lặp để dùng từ điển và kiểu lồng nhau
  private val data =
    s"""with src as (
       |  select id from range(0, $rowCount, 1, 2)
       |)
       |select id
       |  , if(id % 7 = 0, null, id % 2 = 0) as bo
       |  , if(id % 7 = 1, null, cast(id % 100 as tinyint)) as ti
       |  , if(id % 7 = 2, null, cast(id % 1000 as smallint)) as sm
       |  , cast(id as int) as i
       |  , if(id % 7 = 3, null, id * 1000000007) as bi
       |  , case id % 5 when 0 then cast('NaN' as float) when 1 then cast('-0.0' as float)
       |      when 2 then null else cast(id as float) / 3 end as fl
       |  , case id % 5 when 0 then cast('NaN' as double) when 1 then cast('-0.0' as double)
       |      when 2 then cast('Infinity' as double) else cast(id as double) / 7 end as db
       |  , if(id % 9 = 0, null, cast(id as decimal(9, 2))) as d9
       |  , cast(id * 100003 as decimal(18, 4)) as d18
       |  , if(id % 9 = 1, null, cast(id * -1234567891011 as decimal(38, 10))) as d38
       |  , if(id % 11 = 0, null, date_add(date'1500-01-01', cast(id * 70 as int))) as dt
       |  , timestamp_seconds(id * 100003 - 100000000) as ts
       |  , cast(timestamp_seconds(id * 77777) as timestamp_ntz) as ntz
       |  , if(id % 4 = 0, null, concat('chuỗi ', id % 13)) as st
       |  , repeat('x', cast(id % 50 as int)) as long_st
       |  , cast(concat('b', id) as binary) as bin
       |  , make_ym_interval(cast(id % 3 as int), cast(id % 5 as int)) as ym
       |  , make_dt_interval(cast(id % 7 as int), 1, 2, 3.5) as dti
       |  , if(id % 6 = 0, null, array(id, null, id + 1)) as arr
       |  , if(id % 6 = 1, null, map(concat('k', id % 3), cast(id as decimal(38, 2)))) as mp
       |  , if(id % 6 = 2, null, named_struct('a', id, 'b', if(id % 2 = 0, null, concat('s', id))
       |      , 'c', array(named_struct('d', cast(id as double))))) as sc
       |  , if(id % 10 = 0, null, concat('p', id % 3)) as p
       |from src""".stripMargin

  private val smallBatches = Seq(
    "spark.sql.orc.columnarReaderBatchSize" -> "1000",
    "spark.sql.execution.arrow.maxRecordsPerBatch" -> "333")

  private val smallBytes = Seq("spark.sql.execution.arrow.maxBytesPerBatch" -> "4096")

  private val nested = Seq(
    "spark.sql.orc.enableNestedColumnVectorizedReader" -> "true",
    "spark.sql.parquet.enableNestedColumnVectorizedReader" -> "true")

  private def write(format: String, path: String, confs: (String, String)*): Unit = {
    val off = NativeEngineConf.ENABLED.key -> "false"
    withSQLConf((off +: confs): _*) {
      spark.sql(data).write.partitionBy("p").format(format)
        .option("orc.stripe.size", "1024")
        .option("orc.rows.between.memory.checks", "100")
        .save(path)
    }
  }

  private def nativeExecs(plan: SparkPlan): Seq[NativeExec] =
    collectWithSubqueries(plan) { case native: NativeExec => native }

  /** Đoạn Rust nhận thẳng batch cột của bước quét. */
  private def checkColumnarInput(plan: SparkPlan): Unit = {
    val natives = nativeExecs(plan)
    assert(natives.exists(n => VectorToArrowReader.accepts(n.child)), plan.toString)
    assert(natives.forall(n => !n.child.isInstanceOf[ColumnarToRowExec]), plan.toString)
  }

  private def checkScan(query: String, confs: Seq[(String, String)]): Unit =
    checkColumnarInput(checkNative(query, confs: _*))

  test("ORC đủ mọi kiểu, có partition, null và nhiều stripe") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      write("orc", path)
      val query = s"select * from orc.`$path` where id >= 0"
      checkScan(query, nested)
      checkScan(query, nested ++ smallBatches)
      checkScan(query, nested ++ smallBytes)
      val plan = checkNative(query, nested: _*)
      assert(nativeExecs(plan).head.child.metrics("numOutputRows").value == rowCount)
    }
  }

  test("chỉ cột cố định bị cắt theo giới hạn byte") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      write("orc", path)
      checkScan(s"select i + 1 as k, bo, db, d38 from orc.`$path`", smallBytes)
    }
  }

  test("cột metadata ẩn và cột partition là vector hằng") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      write("orc", path)
      checkScan(
        s"""select id + 1 as k, p, _metadata.file_name, _metadata.file_size
           |from orc.`$path`""".stripMargin, nested)
    }
  }

  test("Parquet mà cả bảng Rust không đọc được, gồm cả cột thiếu trong file") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      write("parquet", path)
      val schema = spark.read.parquet(path).schema
        .add("missing", "int").add("missing_struct", "struct<a: int, b: string>")
      spark.read.schema(schema).parquet(path).createOrReplaceTempView("evolved")
      val confs = nested :+ ("spark.sql.files.ignoreCorruptFiles" -> "true")
      Seq(confs, confs ++ smallBytes).foreach { settings =>
        checkColumnarInput(checkPartlyNative(
          "select * from evolved where id >= 0", FallbackReason.FILE_SCAN, settings: _*))
      }
    }
  }

  test("file Parquet có codec lạ do Spark đọc theo cột rồi đưa vào Rust") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      write("parquet", path, "spark.sql.parquet.compression.codec" -> "lz4")
      // Cột INTERVAL làm cả bảng không chạy bằng Rust nên chỉ chọn các cột khác
      val plan = checkNative(
        s"select id + 1 as k, dt, ts, st, arr, sc from parquet.`$path`",
        nested ++ smallBatches: _*)
      assert(nativeExecs(plan).exists(_.metrics.get("sparkFiles").exists(_.value > 0)))
    }
  }

  test("nguồn DataSource V2 đọc Parquet và ORC") {
    Seq("orc", "parquet").foreach { format =>
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        write(format, path)
        val confs = nested :+ ("spark.sql.sources.useV1SourceList" -> "")
        withSQLConf(confs: _*) {
          spark.read.format(format).load(path).createOrReplaceTempView("v2_source")
          Seq(Nil, smallBytes).foreach { settings =>
            val plan = checkNative("select * from v2_source where id >= 0", settings: _*)
            checkColumnarInput(plan)
            assert(collect(plan) { case scan: BatchScanExec => scan }.nonEmpty, plan.toString)
          }
        }
      }
    }
  }

  test("bảng cache dạng cột với kiểu số") {
    createData("numbers",
      s"""select if(id % 7 = 0, null, cast(id as int)) as i
         |  , cast(id as double) / 3 as d
         |  , id % 2 = 0 as b
         |  , cast(id % 100 as tinyint) as t
         |from range($rowCount)""".stripMargin)
    spark.sql("cache table cached_numbers as select * from numbers")
    try {
      checkScan("select i + 1 as k, d, b, t from cached_numbers", smallBytes)
    } finally {
      spark.catalog.uncacheTable("cached_numbers")
    }
  }

  test("bảng cache có chuỗi và kiểu lồng nhau") {
    createData("mixed", data)
    spark.sql("cache table cached_mixed as select * from mixed")
    try {
      checkNative("select * from cached_mixed where id >= 0")
    } finally {
      spark.catalog.uncacheTable("cached_mixed")
    }
  }

  test("LIMIT dừng giữa batch của trình đọc") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      write("orc", path)
      val query = s"select id + 1 as k, st from orc.`$path` where id >= 0 limit 5"
      checkNative(query, smallBatches: _*)
    }
  }
}
