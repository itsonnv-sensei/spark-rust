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

/** to_csv bằng engine, kết quả so với Spark. */
class CsvFunctionSuite extends NativeEngineTestBase {

  test("to_csv trên số, boolean và ngày") {
    createData("v",
      """select id, cast(id as byte) b, cast(id * 100 as short) h, cast(id as int) i,
        |  if(id % 3 = 0, null, id * -1000000007) l, id % 2 = 0 flag,
        |  cast(id as decimal(20, 8)) / 1000000000 m, date_add(date'2020-01-01', cast(id as int)) d
        |from range(50)""".stripMargin)
    checkNative("select to_csv(struct(b, h, i, l, flag, m, d)) from v")
    checkNative("select to_csv(if(id % 5 = 0, null, struct(l, l))) from v")
  }

  test("to_csv trên số thực") {
    assume(Runtime.version().feature() >= 19)
    createData("v",
      """select * from values (1.5d, cast(1.0e7 as float)), (double('NaN'), float('-Infinity')),
        |  (-0.0d, cast(0.001 as float)), (1.0e-10d, cast(null as float)) t(d, f)""".stripMargin)
    checkNative("select to_csv(struct(d, f)) from v")
  }

  test("câu ví dụ của Spark") {
    checkNative("select to_csv(named_struct('a', 1, 'b', 2))")
  }

  test("kiểu và option để Spark tính") {
    createData("v", "select id, array(id) a from range(5)")
    checkFallback("select to_csv(struct(id, a)) from v", FallbackReason.EXPRESSION)
    checkFallback("select to_csv(struct(id, id), map('locale', 'fr-FR')) from v",
      FallbackReason.EXPRESSION)
  }
}
