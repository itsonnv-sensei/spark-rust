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

/** Hàm bitmap vô hướng. */
class BitmapSuite extends NativeEngineTestBase {

  test("vị trí, số nhóm và đếm bit") {
    createData("pos_t",
      """select * from values (1L), (123L), (0L), (-1L), (32768L), (32769L),
        |  (-9223372036854775808L), (9223372036854775807L), (null) as t(v)""".stripMargin)
    checkNative("select bitmap_bit_position(v), bitmap_bucket_number(v) from pos_t")
  }

  test("gộp hai bitmap, báo lỗi khi quá dài") {
    createData("bm_t",
      """select * from values (1, X'F0', X'70'), (2, X'', X'10'), (3, X'102030', X'01'),
        |  (4, null, X'01'), (5, cast(repeat('a', 4097) as binary), X'01') as t(id, a, b)"""
        .stripMargin)
    checkNative("select bitmap_count(a), bitmap_count(b) from bm_t")
    checkNative("select bitmap_and(a, b), bitmap_or(a, b), bitmap_xor(b, a), " +
      "bitmap_andnot(a, b), bitmap_andnot(b, a) from bm_t where id < 5")
    // Chỉ cần lỗi giống Spark, việc so sánh đã kiểm tra điều đó
    checkNativeFails("select bitmap_or(a, b) from bm_t where id = 5", "")
  }
}
