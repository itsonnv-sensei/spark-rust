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

import java.nio.charset.StandardCharsets.UTF_8

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.hive.ql.exec.vector.{BytesColumnVector, LongColumnVector}
import org.apache.orc.{OrcFile, TypeDescription}

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.util.Utils

/** Bỏ row group, cột thêm sau và nới kiểu khi engine đọc ORC, kết quả so với Spark. */
class OrcPruneSuite extends NativeEngineTestBase {

  private val rows = 30000

  private val data =
    s"""select id
      |  , if(id % 11 = 0, null, cast(id as int)) as i
      |  , concat('s', lpad(cast(id as string), 6, '0')) as s
      |  , concat('d', id % 7) as word
      |  , date_add(date'2000-01-01', cast(id / 10 as int)) as dt
      |  , id / 8 as d
      |  , cast(id / 4 as float) as f
      |  , if(id % 13 = 0, null, id % 3 = 0) as b
      |  , cast(id as decimal(20, 3)) as de
      |  , timestamp'2020-01-01 00:00:00' + make_dt_interval(0, 0, 0, cast(id as int)) as ts
      |  , if(id % 9 = 0, null, array(id, null, id + 1)) as arr
      |  , map('k', id) as m
      |  , if(id % 17 = 0, null, named_struct('x', id, 'y', concat('y', id % 5))) as st
      |from range($rows)""".stripMargin

  /** Ghi bằng Spark rồi đặt tên view `t`, đọc lại theo `schema` nếu có. */
  private def withOrc(
      query: String,
      schema: Option[String] = None,
      options: Map[String, String] = Map.empty)(body: => Unit): Unit = withTempPath { path =>
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql(query).coalesce(1).write.options(options).orc(path.getCanonicalPath)
    }
    val reader = schema.map(spark.read.schema(_)).getOrElse(spark.read)
    reader.orc(path.getCanonicalPath).createOrReplaceTempView("t")
    body
  }

  private def metric(plan: SparkPlan, name: String): Long =
    nativePlans(plan).flatMap(_.metrics.get(name)).map(_.value).sum

  /** Engine phải tự đọc, không file nào chuyển cho Spark. */
  private def checkEngineReads(query: String, confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    assert(metric(plan, "sparkFiles") == 0, query)
    assert(metric(plan, "nativeFiles") > 0, query)
    plan
  }

  /** Engine nhận bảng nhưng từ chối file lúc mở, Spark đọc file. */
  private def checkSparkReads(query: String): Unit =
    assert(metric(checkNative(query), "sparkFiles") > 0, query)

  /** Engine tự đọc, bỏ được row group và đọc ít dòng hơn. */
  private def checkPrunes(condition: String): Unit = {
    val plan = checkEngineReads(s"select * from t where $condition")
    assert(metric(plan, "skippedRowGroups") > 0, condition)
    assert(metric(plan, "numInputRows") < rows, condition)
  }

  private val indexed = Map("orc.row.index.stride" -> "1000")

  test("bỏ row group theo thống kê với các cách nén") {
    Seq("none", "snappy", "zlib", "zstd", "lz4").foreach { codec =>
      val options = indexed ++ Map("compression" -> codec, "orc.compress.size" -> "4096")
      withOrc(data, options = options) {
        checkPrunes("id = 12345")
        checkPrunes("id in (5, 25000)")
        checkPrunes("s >= 's012345' and s < 's014000'")
      }
    }
  }

  test("các kiểu điều kiện đẩy xuống") {
    withOrc(data, options = indexed) {
      checkPrunes("id >= 29000")
      checkPrunes("i > 28000 and i < 28100")
      checkPrunes("s = 's012345'")
      checkPrunes("dt = date'2000-01-02'")
      checkPrunes("d > 3700.5")
      checkPrunes("f <= float('10')")
      checkPrunes("id < 100 and word = 'd3'")
    }
  }

  test("nhiều stripe") {
    val options = indexed ++ Map("orc.stripe.size" -> "65536", "orc.compress.size" -> "1024")
    withOrc(data, options = options) {
      checkPrunes("id = 12345")
      checkPrunes("id > 29990")
    }
  }

  test("không row group nào khớp") {
    withOrc(data, options = indexed) {
      val plan = checkEngineReads(
        "select * from t where id = -1", "spark.sql.adaptive.enabled" -> "false")
      assert(metric(plan, "numInputRows") == 0)
    }
  }

  test("tắt đẩy bộ lọc thì không bỏ gì") {
    withOrc(data, options = indexed) {
      val plan = checkEngineReads(
        "select * from t where id = 12345", "spark.sql.orc.filterPushdown" -> "false")
      assert(metric(plan, "skippedRowGroups") == 0)
      assert(metric(plan, "numInputRows") == rows)
    }
  }

  test("cột thêm sau nhận giá trị mặc định") {
    withTable("defaults") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        sql("create table defaults(a int) using orc")
        sql("insert into defaults values (1), (2), (null)")
        sql("alter table defaults add columns (b bigint default 7, c string default 'abc', " +
          "d date default date'2020-05-06', e double default 1.5, " +
          "f decimal(10, 2) default 3.14, g int)")
        sql("insert into defaults values (4, 8, 'x', null, null, 2.00, 9)")
      }
      checkEngineReads("select * from defaults")
      checkEngineReads("select a, b from defaults where b = 7")
      checkEngineReads("select c, g from defaults where a > 1")
    }
  }

  test("nới số nguyên và DECIMAL") {
    val query = "select cast(id % 100 as tinyint) as a, cast(id as smallint) as b" +
      ", cast(id as int) as c, cast(id - 500 as decimal(9, 2)) as d from range(3000)"
    withOrc(query, Some("a smallint, b int, c bigint, d decimal(20, 4)")) {
      checkEngineReads("select *, 1 as them from t")
      checkEngineReads("select * from t where c = 1500 and b > 100")
      checkEngineReads("select * from t where a >= 50")
    }
    withOrc(query, Some("a bigint, b bigint, c bigint, d decimal(9, 2)")) {
      checkEngineReads("select * from t where a < 3")
    }
  }

  test("CHAR và VARCHAR trong file đọc thành STRING") {
    withTempPath { dir =>
      // Spark không ghi CHAR vào ORC nên phải ghi bằng thư viện ORC
      val schema = TypeDescription.fromString("struct<id:bigint,c:char(5),v:varchar(4)>")
      val options = OrcFile.writerOptions(new Configuration()).setSchema(schema)
      val file = new Path(dir.getCanonicalPath, "char.orc")
      Utils.tryWithResource(OrcFile.createWriter(file, options)) { writer =>
        val batch = schema.createRowBatch()
        val ids = batch.cols(0).asInstanceOf[LongColumnVector]
        val chars = batch.cols(1).asInstanceOf[BytesColumnVector]
        val varchars = batch.cols(2).asInstanceOf[BytesColumnVector]
        (0 until 100).foreach { row =>
          ids.vector(row) = row
          chars.setVal(row, s"a${row % 3}".getBytes(UTF_8))
          varchars.setVal(row, s"áà${row % 4} ảãạ".getBytes(UTF_8))
        }
        batch.size = 100
        writer.addRowBatch(batch)
      }
      spark.read.schema("id bigint, c string, v string").orc(dir.getCanonicalPath)
        .createOrReplaceTempView("t")
      checkEngineReads("select *, length(c), length(v) from t")
      checkEngineReads("select * from t where v = 'áà1 '")
      checkSparkReads("select * from t where c = 'a0'")
    }
  }

  test("cột TIME") {
    val query = "select id, make_time(cast(id % 24 as int), 1, 2.5) as tm from range(100)"
    withOrc(query) {
      checkEngineReads("select * from t")
      checkEngineReads("select tm from t where id > 50")
    }
  }

  test("điều kiện trên số thực có NaN hoặc -0.0 thì Spark đọc") {
    withOrc("select id, if(id = 5, double('NaN'), id / 2) as d from range(100)") {
      checkSparkReads("select id from t where d > 10")
      checkSparkReads("select id from t where d > 10 or id = 1")
      checkEngineReads("select d from t where id > 10")
    }
    withOrc("select id, id / 2 as d from range(100)") {
      val (_, plan) = compare("select id from t where d = double('-0.0')", Nil)
      assert(fallbacks(plan).exists(_.reason == FallbackReason.FILE_SCAN))
    }
  }
}
