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
import java.nio.file.Files
import java.time.ZoneId

import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.withDefaultTimeZone
import org.apache.spark.sql.internal.SQLConf

/** So kết quả đọc ngày giờ theo lịch cũ của engine với Spark. */
class RebaseSuite extends ParquetTestBase {

  private val Avro = "org.apache.spark.sql.avro.AvroFileFormat"

  private val Zones = Seq("UTC", "America/Los_Angeles", "Asia/Ho_Chi_Minh")

  // Các ngày quanh mốc đổi lịch 1582-10-15, năm 1900, năm 1 và quanh 1970
  private val data =
    """with src as (
      |  select id, element_at(array('0001-01-01', '0001-03-01', '1000-02-28', '1000-03-01'
      |    , '1582-10-04', '1582-10-05', '1582-10-14', '1582-10-15', '1582-10-16'
      |    , '1899-12-31', '1900-01-01', '1969-12-31', '1970-01-01', '2020-02-29')
      |    , cast(id % 14 + 1 as int)) as s
      |  from range(600)
      |)
      |select id
      |  , if(id % 17 = 0, null, cast(s as date)) as d
      |  , if(id % 19 = 0, null, cast(concat(s, ' 12:34:56.123456') as timestamp)) as ts
      |  , cast(concat(s, ' 00:00:01') as timestamp_ntz) as ntz
      |  , named_struct('d', cast(s as date), 't', cast(concat(s, ' 23:59:59') as timestamp)) as st
      |  , array(cast(s as date), null) as arr
      |  , map('k', cast(concat(s, ' 05:00:00') as timestamp)) as m
      |from src""".stripMargin

  // Ngày trước năm 1 nằm ngoài bảng đổi lịch, Spark tính bằng lớp lịch của Java
  private val beforeTables =
    "select id, date_sub(date'0001-01-01', cast(id as int) + 1) as d from range(20)"

  /** Đặt múi giờ cho cả phiên lẫn JVM, ghi file theo lịch cũ. */
  private def inZone(zone: String)(body: => Unit): Unit =
    withDefaultTimeZone(ZoneId.of(zone)) {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
        SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY",
        "spark.sql.avro.datetimeRebaseModeInWrite" -> "LEGACY")(body)
    }

  /** Ghi bằng Spark thành một file Parquet rồi đặt tên view `t`. */
  private def withParquet(query: String, options: Map[String, String] = Map.empty)(
      body: => Unit): Unit = withTempPath { path =>
    writeParquet(spark.sql(query).coalesce(1), path, options)
    registerParquet(path)(body)
  }

  private def registerParquet(path: File)(body: => Unit): Unit = withTempView("t") {
    spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
    body
  }

  /** Ghi bằng Spark thành một file Avro rồi đặt tên view `t`. */
  private def withAvro(query: String)(body: => Unit): Unit = withTempPath { path =>
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql(query).coalesce(1).write.format(Avro).save(path.getCanonicalPath)
    }
    withTempView("t") {
      spark.read.format(Avro).load(path.getCanonicalPath).createOrReplaceTempView("t")
      body
    }
  }

  /** File do Spark bản cũ ghi, nằm sẵn trong gói test của sql/core. */
  private def withOldFile(name: String)(body: => Unit): Unit = withTempPath { dir =>
    assert(dir.mkdirs())
    val stream = getClass.getClassLoader.getResourceAsStream(s"test-data/$name")
    assert(stream != null, name)
    try Files.copy(stream, new File(dir, name).toPath) finally stream.close()
    registerParquet(dir)(body)
  }

  test("Parquet ghi ở LEGACY do engine đọc ở nhiều múi giờ") {
    Zones.foreach { zone =>
      Seq("TIMESTAMP_MICROS", "TIMESTAMP_MILLIS", "INT96").foreach { timestampType =>
        inZone(zone) {
          withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> timestampType) {
            withClue(s"$zone $timestampType: ") {
              withParquet(data) {
                checkReadByRust("select * from t")
                // File do Spark ghi tự cho biết lịch nên chế độ cấu hình không có tác dụng
                checkReadByRust("select d, ts from t",
                  SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "EXCEPTION",
                  SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "EXCEPTION")
              }
            }
          }
        }
      }
    }
  }

  test("cột ngày giờ có và không mã hoá từ điển") {
    inZone("Asia/Ho_Chi_Minh") {
      Seq("true", "false").foreach { dictionary =>
        withParquet(data, Map("parquet.enable.dictionary" -> dictionary)) {
          checkReadByRust("select * from t")
        }
      }
    }
  }

  test("bảng đổi lịch lấy theo múi giờ ghi trong file") {
    withTempPath { path =>
      inZone("America/Los_Angeles") {
        writeParquet(spark.sql(data).coalesce(1), path)
      }
      withDefaultTimeZone(ZoneId.of("Asia/Ho_Chi_Minh")) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          registerParquet(path) {
            checkReadByRust("select * from t")
          }
        }
      }
    }
  }

  test("file ở lịch mới giữ nguyên ngày cổ") {
    withSQLConf(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED") {
      withParquet(data)(checkReadByRust("select * from t"))
      withParquet(beforeTables)(checkReadByRust("select * from t"))
    }
  }

  test("điều kiện trên cột lịch cũ không bỏ nhầm row group") {
    Seq("TIMESTAMP_MICROS", "INT96").foreach { timestampType =>
      inZone("America/Los_Angeles") {
        withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> timestampType) {
          withParquet(s"$data order by d", Map("parquet.block.size" -> "1024")) {
            Seq(
              "d < date'1582-10-15'",
              "d = date'1000-03-01'",
              "d >= date'1900-01-01'",
              "ts < timestamp'1582-10-15 00:00:00'"
            ).foreach { condition =>
              checkReadByRust(s"select id, d, ts from t where $condition")
            }
          }
        }
      }
    }
  }

  test("file của Spark 2.4 và 3.2 đọc giống Spark") {
    val kinds = Seq("date", "timestamp_micros", "timestamp_millis")
      .flatMap(kind => Seq("2_4_5", "2_4_6", "3_2_0").map(kind -> _)) ++
      Seq("timestamp_int96_plain", "timestamp_int96_dict")
        .flatMap(kind => Seq("2_4_5", "2_4_6").map(kind -> _))
    kinds.foreach { case (kind, version) =>
      withOldFile(s"before_1582_${kind}_v$version.snappy.parquet") {
        Seq("America/Los_Angeles", "Asia/Ho_Chi_Minh").foreach { zone =>
          withDefaultTimeZone(ZoneId.of(zone)) {
            Seq("CORRECTED", "LEGACY").foreach { mode =>
              withClue(s"$kind $version $zone $mode: ") {
                checkReadByRust("select * from t",
                  SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> mode,
                  SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> mode)
              }
            }
          }
        }
      }
    }
  }

  test("chế độ EXCEPTION với file không ghi phiên bản báo lỗi như Spark") {
    withOldFile("before_1582_date_v2_4_5.snappy.parquet") {
      checkNativeFails("select * from t", "INCONSISTENT_BEHAVIOR_CROSS_VERSION",
        SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "EXCEPTION",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
    }
  }

  test("ngày trước bảng đổi lịch thì Spark đọc file Parquet") {
    inZone("UTC") {
      withParquet(beforeTables) {
        checkFiles("select * from t", 0, 1)()
      }
    }
  }

  test("Avro ghi ở LEGACY do engine đọc ở nhiều múi giờ") {
    Zones.foreach { zone =>
      inZone(zone) {
        withClue(s"$zone: ") {
          withAvro(data) {
            checkReadByRust("select * from t")
            checkReadByRust("select id, ts from t where d < date'1582-10-15'")
          }
        }
      }
    }
  }

  test("ngày trước bảng đổi lịch thì Spark đọc file Avro") {
    inZone("UTC") {
      withAvro(beforeTables) {
        checkFiles("select * from t", 0, 1)()
      }
    }
  }
}
