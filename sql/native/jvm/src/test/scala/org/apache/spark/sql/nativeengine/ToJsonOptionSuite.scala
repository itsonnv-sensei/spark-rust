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

/** to_json có option, so kết quả Spark với Rust. */
class ToJsonOptionSuite extends NativeEngineTestBase {

  private val source =
    """(select named_struct(
      |    'ngày', d, 'ts', t, 'ntz', n, 'rỗng', cast(null as int),
      |    'm', map(d, t), 'a', array(struct(d as d, n as n))) as s
      |  from values
      |    (date'2024-03-05', timestamp'2024-03-05 01:02:03.456789',
      |      timestamp_ntz'2024-03-05 01:02:03'),
      |    (date'1500-01-01', timestamp'1890-01-01 00:00:00',
      |      timestamp_ntz'1969-12-31 23:59:59.999999'),
      |    (cast(null as date), cast(null as timestamp), cast(null as timestamp_ntz))
      |    as v(d, t, n))""".stripMargin

  private def query(options: String): String = s"select to_json(s, map($options)) from $source"

  test("to_json theo định dạng ngày và giờ") {
    Seq(
      "'dateFormat', 'dd/MM/yyyy'",
      "'timestampFormat', 'dd-MM-yyyy HH:mm:ss.SSSSSSXXX'",
      "'timestampFormat', 'yyyy-MM-dd HH:mm:ss[.SSS][XXX]'",
      "'timestampNTZFormat', 'yyyy/MM/dd HH:mm'",
      "'DATEFORMAT', 'yyyyMMdd', 'timestampformat', 'yyyy-MM'").foreach { options =>
      checkNative(query(options))
    }
  }

  test("to_json theo múi giờ và cách ghi trường null") {
    Seq(
      "'timeZone', 'Asia/Ho_Chi_Minh'",
      "'timeZone', 'America/New_York', 'timestampFormat', 'yyyy-MM-dd HH:mmXXXXX'",
      "'timeZone', '+05:30'",
      "'ignoreNullFields', 'false'",
      "'sortKeys', 'true'",
      "'ignoreNullFields', 'true', 'pretty', 'false'").foreach { options =>
      checkNative(query(options))
    }
  }

  test("to_json có option engine chưa làm thì để Spark chạy") {
    Seq(
      "'pretty', 'true'",
      "'locale', 'vi-VN'").foreach { options =>
      checkFallback(query(options), FallbackReason.EXPRESSION)
    }
  }
}
