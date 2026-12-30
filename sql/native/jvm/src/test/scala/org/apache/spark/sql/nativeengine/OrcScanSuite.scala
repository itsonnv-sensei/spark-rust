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

import java.nio.file.Paths
import java.util.TimeZone

/** So kết quả đọc ORC của engine với Spark. */
class OrcScanSuite extends NativeEngineTestBase {

  private val data =
    """select id
      |  , if(id % 11 = 0, null, id % 2 = 0) as b
      |  , cast(id % 100 as tinyint) as t
      |  , cast(id as smallint) as s
      |  , if(id % 5 = 0, null, cast(id as int)) as i
      |  , id * 1000000007 as l
      |  , case id % 4 when 0 then float('NaN') when 1 then float('-0.0')
      |      else cast(id / 3 as float) end as f
      |  , case id % 4 when 0 then double('NaN') when 1 then double('-0.0') else id / 7 end as d
      |  , if(id % 7 = 0, null, concat('tu', id % 13)) as str
      |  , cast(concat('b', id) as binary) as bin
      |  , cast(id - 500 as decimal(9, 2)) as d1
      |  , cast(id * 123456789.0123 as decimal(38, 10)) as d2
      |  , date_add(date'2020-01-01', cast(id as int)) as dt
      |  , timestamp'2020-03-07 23:59:59.123456' + make_dt_interval(0, cast(id as int)) as ts
      |  , timestamp_ntz'2020-03-07 23:59:59.000001' + make_dt_interval(0, cast(id as int)) as ntz
      |  , make_ym_interval(0, cast(id as int)) as ym
      |  , make_dt_interval(cast(id as int)) as days
      |  , if(id % 9 = 0, null, array(id, null, id + 1)) as arr
      |  , map('k', id, concat('k', id % 3), null) as m
      |  , if(id % 6 = 0, null
      |      , named_struct('x', id, 'y', array(timestamp'2021-06-01 00:00:00'))) as st
      |from range(3000)""".stripMargin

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

  private def fileCount(query: String, metric: String, confs: (String, String)*): Long =
    nativePlans(checkNative(query, confs: _*))
      .flatMap(_.metrics.get(metric)).map(_.value).sum

  /** Engine phải tự đọc, không file nào chuyển cho Spark. */
  private def checkEngineReads(query: String, confs: (String, String)*): Unit = {
    assert(fileCount(query, "sparkFiles", confs: _*) == 0, query)
    assert(fileCount(query, "nativeFiles", confs: _*) > 0, query)
  }

  /** Engine nhận bảng nhưng từ chối file lúc mở, Spark đọc file. */
  private def checkSparkReads(query: String): Unit =
    assert(fileCount(query, "sparkFiles") > 0, query)

  test("mọi kiểu với các cách nén") {
    Seq("none", "snappy", "zlib", "zstd", "lz4").foreach { codec =>
      withOrc(data, options = Map("compression" -> codec)) {
        checkEngineReads("select *, 1 as them from t")
        checkEngineReads("select str, arr, st from t where i > 100")
        checkEngineReads("select count(*) from t")
      }
    }
  }

  test("nhiều stripe và cắt file") {
    withOrc(data, options = Map("orc.stripe.size" -> "4096", "orc.compress.size" -> "1024")) {
      checkEngineReads("select *, 1 as them from t", "spark.sql.files.maxPartitionBytes" -> "4096",
        "spark.sql.files.openCostInBytes" -> "0")
    }
  }

  test("cột từ điển") {
    withOrc("select concat('v', id % 3) as s from range(20000)",
        options = Map("orc.dictionary.key.threshold" -> "1.0")) {
      checkEngineReads("select s from t")
    }
  }

  test("thêm cột sau, bỏ cột và đổi hoa thường") {
    val query = "select id as Ab, named_struct('X', id) as st from range(100)"
    withOrc(query, Some("aB bigint, moi string, ST struct<x: bigint, z: int>")) {
      checkEngineReads("select *, 1 as them from t")
      checkEngineReads("select moi from t")
    }
  }

  test("bảng Hive cũ đặt tên cột theo vị trí") {
    val query = "select id as _col0, concat('a', id) as _col1 from range(100)"
    withOrc(query, Some("a bigint, b string, c int")) {
      checkEngineReads("select c, b, a from t")
    }
  }

  test("cột phân vùng và cột _metadata") {
    withTempPath { path =>
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql("select id, id % 3 as p from range(100)")
          .write.partitionBy("p").orc(path.getCanonicalPath)
      }
      spark.read.orc(path.getCanonicalPath).createOrReplaceTempView("t")
      checkEngineReads("select *, 1 as them from t")
      val table = s"orc.`${path.getCanonicalPath}`"
      checkEngineReads(s"select p, id, _metadata.file_name from $table")
    }
  }

  test("file không có dòng") {
    withOrc("select id from range(10) where id < 0", Some("id bigint")) {
      checkNative("select * from t", "spark.sql.adaptive.enabled" -> "false")
    }
  }

  test("nới FLOAT sang DOUBLE thì Spark đọc file") {
    withOrc("select cast(id / 3 as float) as a from range(100)", Some("a double")) {
      checkSparkReads("select a from t")
    }
  }

  test("ngày và thời điểm cổ thì Spark đọc file") {
    withOrc("select date'1000-01-01' as d from range(10)") {
      checkSparkReads("select d from t")
    }
    withOrc("select timestamp'1800-01-01 00:00:00' as ts from range(10)") {
      checkSparkReads("select ts from t")
    }
  }

  test("file ORC mẫu của Spark, gồm file do Hive cũ ghi") {
    val home = sys.props("spark.test.home")
    Seq("sql/core/src/test/resources/test-data/before_1582_date_v2_4.snappy.orc",
      "sql/core/src/test/resources/test-data/before_1582_ts_v2_4.snappy.orc",
      "sql/core/src/test/resources/test-data/TestStringDictionary.testRowIndex.orc",
      "sql/hive/src/test/resources/data/files/orc_split_elim.orc",
      "sql/connect/common/src/test/resources/query-tests/test-data/users.orc").foreach { file =>
      val path = Paths.get(home, file).toString
      checkNative(s"select *, 1 as them from orc.`$path`")
      checkNative(s"select count(*) from orc.`$path`")
    }
  }

  test("file có TIMESTAMP nano giây thì Spark đọc") {
    withSQLConf("spark.sql.timestampNanosTypes.enabled" -> "true") {
      withOrc("select id, timestamp_seconds(1700000000 + id) as ts, " +
          "cast(timestamp_seconds(1700000000 + id) as timestamp(9)) as nano from range(10)",
          Some("id bigint, ts timestamp")) {
        checkSparkReads("select id + 1 from t")
      }
    }
  }

  test("thời điểm quanh lúc đổi giờ ở nhiều múi giờ JVM") {
    val query = "select timestamp_micros(base + id * 1799000001L) as ts, array(timestamp_micros(" +
      "base - id * 1799000001L)) as xs from (select explode(sequence(0, 499)) as id) cross join " +
      "(select explode(array(1710050000000000, 1730600000000000, 1325200000000000, " +
      "-1000000000000000)) as base)"
    val original = TimeZone.getDefault
    Seq("UTC", "Asia/Ho_Chi_Minh", "America/Los_Angeles", "Pacific/Apia").foreach { zone =>
      try {
        TimeZone.setDefault(TimeZone.getTimeZone(zone))
        withOrc(query) {
          checkEngineReads("select ts, xs from t")
        }
      } finally {
        TimeZone.setDefault(original)
      }
    }
  }

  test("tắt cấu hình thì Spark đọc cả bảng") {
    withOrc("select id from range(10)") {
      withSQLConf("spark.sql.nativeEngine.orc.enabled" -> "false") {
        checkFallback("select id from t", FallbackReason.FILE_SCAN)
      }
    }
  }
}
