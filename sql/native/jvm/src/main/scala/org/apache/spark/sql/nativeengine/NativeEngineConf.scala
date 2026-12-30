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

import org.apache.spark.internal.config.{ConfigEntry, OptionalConfigEntry}
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf

private[sql] object NativeEngineConf {

  /** Tên lớp cần đặt vào `spark.sql.extensions` để bật engine. */
  val EXTENSIONS_CLASS = "org.apache.spark.sql.nativeengine.NativeEngineExtensions"

  val ENABLED: ConfigEntry[Boolean] = SQLConf.buildConf("spark.sql.nativeEngine.enabled")
    .doc("Khi true, các toán tử được hỗ trợ chạy bằng engine Rust. Phần còn lại chạy bằng Spark. " +
      s"Chỉ có tác dụng khi spark.sql.extensions có $EXTENSIONS_CLASS.")
    .version("5.0.0")
    .booleanConf
    .createWithDefault(true)

  val PARQUET_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.parquet.enabled")
      .doc("Khi true, engine Rust tự đọc file Parquet nằm ngay dưới một đoạn Rust. " +
        "File nào engine không đọc được thì Spark đọc file đó.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val TEXT_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.text.enabled")
      .doc("Khi true, engine Rust tự đọc file TEXT, JSON, CSV nằm ngay dưới một đoạn Rust.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val ORC_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.orc.enabled")
      .doc("Khi true, engine Rust tự đọc file ORC nằm ngay dưới một đoạn Rust. " +
        "File nào engine không đọc được thì Spark đọc file đó.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val AVRO_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.avro.enabled")
      .doc("Khi true, engine Rust tự đọc file Avro nằm ngay dưới một đoạn Rust. " +
        "File nào engine không đọc được thì Spark đọc file đó.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val SHUFFLE_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.shuffle.enabled")
      .doc("Khi true, shuffle đứng sau một đoạn Rust ghi và đọc dữ liệu dạng cột.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val PARQUET_WRITE_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.parquet.write.enabled")
      .doc("Khi true, nội dung file Parquet của dữ liệu do Rust tính được mã hoá bằng Rust. " +
        "Đường dẫn, commit và thống kê vẫn do Spark lo.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val PARQUET_WRITE_ROW_SOURCE_MIN_BYTES: ConfigEntry[Long] =
    SQLConf.buildConf("spark.sql.nativeEngine.parquet.write.rowSourceMinBytes")
      .doc("Dữ liệu do Spark trả dạng dòng chỉ được ghi bằng Rust khi ước lượng kích thước " +
        "từ chừng này trở lên.")
      .version("5.0.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(1024L * 1024)

  val HOST_EXPRESSIONS_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.hostExpressions.enabled")
      .doc("Khi true, toán tử có biểu thức hoặc hàm gộp chưa có bản Rust vẫn chạy bằng engine. " +
        "Engine gửi các cột mà phần đó đọc về cho Spark tính theo lô.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val TEXT_WRITE_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.text.write.enabled")
      .doc("Khi true, nội dung file TEXT, CSV, JSON của dữ liệu do Rust tính được ghi bằng Rust.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val AVRO_WRITE_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.avro.write.enabled")
      .doc("Khi true, nội dung file Avro của dữ liệu do Rust tính được ghi bằng Rust.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val ORC_WRITE_ENABLED: ConfigEntry[Boolean] =
    SQLConf.buildConf("spark.sql.nativeEngine.orc.write.enabled")
      .doc("Khi true, nội dung file ORC của dữ liệu do Rust tính được ghi bằng Rust.")
      .version("5.0.0")
      .booleanConf
      .createWithDefault(true)

  val LIBRARY_PATH: OptionalConfigEntry[String] =
    SQLConf.buildConf("spark.sql.nativeEngine.libraryPath")
      .doc("Đường dẫn tuyệt đối tới thư viện native của engine, giống nhau trên mọi máy. " +
        "Khi không đặt, thư viện được tìm theo java.library.path.")
      .version("5.0.0")
      .stringConf
      .createOptional
}

/** Đánh dấu toán tử thật sự chạy bằng Rust. Test dựa vào đây để biết engine có chạy hay không. */
private[sql] trait NativePlan extends SparkPlan
