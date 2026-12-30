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

import org.apache.spark.sql.internal.SQLConf

/** Chuyển múi giờ, tên ngày tháng, hàm bit, và hàm tính theo vị trí dòng trong partition. */
class CalendarPositionSuite extends NativeEngineTestBase {

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"

  override def beforeAll(): Unit = {
    super.beforeAll()
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql("select id, if(id % 17 = 0, null, " +
        "timestamp_micros(id * 86399123456L * 11 - 3000000000000000L)) as ts, " +
        "cast(if(id % 13 = 0, null, timestamp_micros(id * 3600000000L * 731)) " +
        "as timestamp_ntz) as ntz, " +
        "if(id % 11 = 0, null, date_add(date'1890-12-28', cast(id * 97 as int))) as d, " +
        "cast(id % 70 - 3 as int) as i, (id - 200) * 98765432109L as l, id % 2 = 0 as b, " +
        "case id % 9 when 0 then double('NaN') when 1 then double('Infinity') when 2 then -0.0d " +
        "when 3 then double('-Infinity') when 4 then 1e-310d when 5 then 0.5d when 6 then 2.5d " +
        "else (id - 100) * 1.234567891234d end as f from range(0, 400, 1, 3)")
        .write.format("parquet").saveAsTable("moments")
    }
  }

  override def afterAll(): Unit = {
    try spark.sql("drop table if exists moments") finally super.afterAll()
  }

  test("đổi múi giờ") {
    Seq("Asia/Ho_Chi_Minh", "America/New_York", "UTC", "+05:30", "Europe/London", "GMT-3",
      "Australia/Lord_Howe", "America/St_Johns").foreach { zone =>
      checkNative(s"select ts, from_utc_timestamp(ts, '$zone'), to_utc_timestamp(ts, '$zone') " +
        "from moments")
      checkNative(s"select convert_timezone('$zone', 'America/Los_Angeles', ntz), " +
        s"convert_timezone('Europe/Brussels', '$zone', ntz) from moments", smallBatch)
    }
    compare("select from_utc_timestamp(ts, 'Khong/Co') from moments", Nil)
    compare("select from_utc_timestamp(ts, if(b, 'UTC', '+01:00')) from moments", Nil)
  }

  test("tên ngày và tháng") {
    checkNative("select d, dayname(d), monthname(d) from moments")
  }

  test("hàm bit và số") {
    checkNative("select bit_count(i), bit_count(l), bit_count(b), " +
      "bit_count(cast(i as tinyint)), bit_count(cast(i as smallint)) from moments")
    checkNative("select bit_get(l, 0), bit_get(l, 63), bit_get(cast(i as tinyint), 7) " +
      "from moments")
    checkNativeFails("select bit_get(l, 64) from moments", "INVALID_PARAMETER_VALUE")
    checkNative("select factorial(i) from moments")
    checkNative("select f, rint(f), degrees(f), radians(f) from moments")
  }

  test("logarit giống từng bit") {
    Seq(ansi, legacy).foreach { mode =>
      checkNative("select f, ln(f), log2(f), log10(f), ln(id), log2(id), log10(id * id + 0.1d) " +
        "from moments", mode)
    }
  }

  test("hàm theo vị trí trên nhiều partition") {
    val calls = "monotonically_increasing_id(), spark_partition_id(), rand(0), rand(-7), " +
      "randn(5), uniform(10, 20, 0), uniform(-5, 5, 9)"
    Seq(Nil, Seq(smallBatch)).foreach { confs =>
      compare(s"select id, $calls from range(0, 20000, 1, 4)", confs)
      compare(s"select id, $calls from moments", confs)
    }
    checkNative("select id + 1, monotonically_increasing_id() + id, rand(3) * 2 " +
      "from moments where id % 3 = 1")
  }

  test("uuid có seed giống Spark") {
    compare("select id, uuid(7) from range(0, 3000, 1, 2)", Nil)
    compare("select id, uuid(7) from moments", Seq(smallBatch))
  }

  test("hàm theo vị trí sau bộ lọc, trong truy vấn con và sau UNION") {
    checkNative("select * from (select id, rand(7) as r from moments) where r < 0.5")
    checkNative("select id, monotonically_increasing_id() from moments where i > 5", smallBatch)
    compare("select id, monotonically_increasing_id(), rand(1) from " +
      "(select id from moments union all select id + 1000 from moments where b)", Nil)
    compare("select i, rand(1), spark_partition_id() from (select i from moments group by i)", Nil)
    compare("select id, case when b then rand(2) else 0 end from moments", Nil)
  }

  test("dòng lỗi trong cùng Project với hàm theo vị trí") {
    compare("select monotonically_increasing_id(), 100 div (id - 150) from moments", Seq(ansi))
  }
}
