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

import org.apache.avro.Schema
import org.apache.avro.file.DataFileWriter
import org.apache.avro.generic.{GenericData, GenericDatumWriter, GenericRecord}

/** Các ca đọc file mà kết quả của engine dễ lệch với Spark. */
class ReviewSuite extends NativeEngineTestBase {

  /** Ghi ORC bằng Spark rồi đặt tên view `t`. */
  private def withOrcData(query: String, options: Map[String, String] = Map.empty)(
      body: => Unit): Unit = withTempPath { path =>
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql(query).write.options(options).orc(path.getCanonicalPath)
    }
    spark.read.orc(path.getCanonicalPath).createOrReplaceTempView("t")
    body
  }

  test("row group chỉ có -0.0 bị bỏ qua giống ORC Java") {
    // Stripe có min -1 và max 1, riêng row group đầu chỉ có -0.0
    val query =
      """select case when id < 1000 then double('-0.0')
        |    when id % 2 = 0 then double(-1) else double(1) end as d
        |from range(0, 2000, 1, 1)""".stripMargin
    withOrcData(query, Map("orc.row.index.stride" -> "1000")) {
      checkNative("select count(*) from t where d = 0.0D")
      checkNative("select count(*) from t where d >= 0.0D")
    }
  }

  test("thống kê chuỗi ORC xét theo thứ tự UTF-16 giống ORC Java") {
    // Ký tự ngoài mặt phẳng cơ bản đứng trước theo UTF-16 nhưng đứng sau theo byte
    withOrcData("select cast(X'F0908080' as string) as s from range(0, 10, 1, 1)") {
      checkNative("select count(*) from t where s > cast(X'EE8080' as string)")
    }
  }

  test("thống kê chuỗi ORC đã mất byte gốc thì không được bỏ dữ liệu theo byte") {
    // Byte sai UTF-8 được ORC ghi vào thống kê thành ký tự thay thế
    withOrcData("select cast(X'FF' as string) as s from range(0, 10, 1, 1)") {
      checkNative("select count(*) from t where s > cast(X'F0908080' as string)")
    }
  }

  test("LONG có loại logic custom-decimal không đọc thành TIMESTAMP") {
    val schema = new Schema.Parser().parse(
      """{"type": "record", "name": "R", "fields": [{"name": "ts", "type":
        |  {"type": "long", "logicalType": "custom-decimal", "precision": 10, "scale": 2}}]}"""
        .stripMargin)
    withTempDir { dir =>
      val writer =
        new DataFileWriter[GenericRecord](new GenericDatumWriter[GenericRecord](schema))
      writer.create(schema, new File(dir, "part.avro"))
      val record = new GenericData.Record(schema)
      record.put("ts", Long.box(123L))
      writer.append(record)
      writer.close()
      spark.read.format("org.apache.spark.sql.avro.AvroFileFormat").schema("ts timestamp")
        .load(dir.getCanonicalPath).createOrReplaceTempView("t")
      checkNativeFails("select ts from t where ts is not null", "FAILED_READ_FILE",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.avro.datetimeRebaseModeInRead" -> "CORRECTED")
    }
  }
}
