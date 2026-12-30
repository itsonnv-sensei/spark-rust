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

/** percentile_approx và các hàm gộp bitmap. */
class ApproxPercentileSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("numbers",
      """select id % 5 as k
        |  , if(id % 11 = 0, null, cast(id % 97 as int)) as i
        |  , cast(id % 256 - 128 as tinyint) as b
        |  , id * 1000003 as l
        |  , if(id % 13 = 0, double('NaN'), id / 7.0d) as d
        |  , cast(id % 31 as float) as f
        |  , cast(id / 100.0 as decimal(12, 2)) as m
        |  , date_add(date'2020-01-01', cast(id % 400 as int)) as day
        |  , timestamp_seconds(id * 3600) as ts
        |  , make_ym_interval(0, cast(id % 40 as int)) as ym
        |  , make_dt_interval(cast(id % 9 as int)) as dt
        |from range(20000)""".stripMargin)
  }

  test("percentile_approx trên mọi kiểu được nhận") {
    Seq("i", "b", "l", "d", "f", "m", "day", "ts", "ym", "dt").foreach { column =>
      checkNative(s"select k, percentile_approx($column, array(0.0, 0.25, 0.5, 0.99, 1.0)) " +
        "from numbers group by k")
      checkNative(s"select percentile_approx($column, 0.5) from numbers")
    }
  }

  test("độ chính xác thấp buộc vùng đệm phải nén") {
    Seq(1, 10, 100, 1000).foreach { accuracy =>
      checkNative(s"select k, approx_percentile(l, array(0.9, 0.1, 0.5), $accuracy) " +
        "from numbers group by k")
      checkNative(s"select approx_percentile(d, array(0.3, 0.7), $accuracy) from numbers")
    }
  }

  test("không có giá trị, mảng phần trăm rỗng và FILTER") {
    checkNative("select percentile_approx(i, 0.5) from numbers where i is null")
    checkNative("select k, percentile_approx(i, array(0.5)) filter (where i > 1000) " +
      "from numbers group by k")
    checkNative("select percentile_approx(i, 0.5) filter (where i > 10), count(*) from numbers")
  }

  test("bitmap_construct_agg và các phép gộp bitmap") {
    checkNative("select k, hex(bitmap_construct_agg(bitmap_bit_position(l))) " +
      "from numbers group by k")
    createData("bitmaps",
      "select id % 3 as k, if(id % 7 = 0, null, unhex(hex(id * 2654435761))) as v " +
        "from range(100)")
    Seq("bitmap_or_agg", "bitmap_and_agg", "bitmap_xor_agg").foreach { name =>
      checkNative(s"select k, hex($name(v)) from bitmaps group by k")
      checkNative(s"select hex($name(v)) from bitmaps where v is null")
    }
  }
}
