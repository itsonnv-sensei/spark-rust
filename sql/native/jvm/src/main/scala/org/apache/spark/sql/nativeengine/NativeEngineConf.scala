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
