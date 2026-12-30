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

/** gcd, lcm, truncate, pi, e, sign và width_bucket trên INTERVAL và TIME. */
class MathExtraSuite extends NativeEngineTestBase {

  private val noFolding = SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
    "org.apache.spark.sql.catalyst.optimizer.ConstantFolding"

  test("gcd và lcm") {
    createData("gcd_t",
      """select * from values (1, 24L, 36L), (2, -24L, 36L), (3, 0L, 0L), (4, 0L, 5L),
        |  (5, -9223372036854775808L, -1L), (6, 9223372036854775807L, 2L),
        |  (7, -9223372036854775808L, 0L), (8, null, 1L) as t(id, a, b)""".stripMargin)
    withSQLConf("spark.sql.ansi.enabled" -> "false") {
      checkNative("select gcd(a, b), lcm(a, b), gcd(cast(id as tinyint), a) from gcd_t")
    }
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      checkNativeFails("select lcm(a, b) from gcd_t where id = 6", "ARITHMETIC_OVERFLOW")
    }
  }

  test("truncate") {
    createData("tr_t",
      """select cast(v as double) as d, cast(v as float) as f,
        |  cast(v as decimal(12, 4)) as m, cast(v as bigint) as l
        |from values (1234.5678), (-1234.5678), (0.0), (-0.0001), (99999.9999) as t(v)"""
        .stripMargin)
    withEachAnsiMode {
      checkNative("select truncate(d, 2), truncate(d, -2), truncate(f, 1), truncate(m, 2), " +
        "truncate(m, -2), truncate(l, -2), truncate(l, 3), truncate(d) from tr_t")
    }
  }

  test("pi và e khi chưa gộp hằng") {
    createData("pi_t", "select id from range(3)")
    checkNative("select id, pi(), e() from pi_t", noFolding)
  }

  test("sign và width_bucket trên INTERVAL, TIME") {
    createData("iv_t",
      """select make_ym_interval(v, v) as y, make_dt_interval(v, v) as d,
        |  make_time(12 + v, 30, 0) as t
        |from values (-3), (0), (1), (7), (11) as t(v)""".stripMargin)
    checkNative("select sign(y), signum(d) from iv_t")
    checkNative(
      """select width_bucket(y, interval '0' year, interval '10' year, 10),
        |  width_bucket(d, interval '10' day, interval '0' day, 4),
        |  width_bucket(t, time'09:00:00', time'17:00:00', 8)
        |from iv_t""".stripMargin)
  }
}
