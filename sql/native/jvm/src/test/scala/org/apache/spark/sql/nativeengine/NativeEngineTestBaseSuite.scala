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

import scala.concurrent.duration._

import org.scalatest.exceptions.{TestFailedDueToTimeoutException, TestFailedException}

import org.apache.spark.sql.util.ArrowUtils

/** Kiểm tra chính khung test: nó phải báo hỏng khi engine không chạy hoặc khi kết quả lệch. */
class NativeEngineTestBaseSuite extends NativeEngineTestBase {

  test("checkNative báo hỏng khi câu truy vấn chỉ chạy bằng Spark") {
    val e = intercept[TestFailedException] {
      checkNative("select id from range(3)")
    }
    assert(e.getMessage.contains("chạy hoàn toàn bằng Spark"))
  }

  test("checkFallback báo hỏng khi không có lý do mong đợi") {
    val e = intercept[TestFailedException] {
      checkFallback("select id from range(3)", FallbackReason.COLLATION)
    }
    assert(e.getMessage.contains("Không thấy lý do COLLATION"))
  }

  test("báo hỏng khi kết quả hai lần chạy khác nhau") {
    // Mỗi lần chạy sinh một giá trị ngẫu nhiên mới.
    val e = intercept[TestFailedException] {
      checkNative("select uuid() from range(1)")
    }
    assert(e.getMessage.contains("Engine khác Spark"))
  }

  test("lỗi trong task giữ đủ điều kiện lỗi và vị trí trong câu truy vấn") {
    // Hàm chỉ Spark tính được khiến cả câu truy vấn do Spark chạy.
    registerSparkOnly()
    val e = intercept[TestFailedException] {
      checkNative("select 10 / (id - 1), spark_only(cast(id as string)) from range(3)",
        "spark.sql.ansi.enabled" -> "true")
    }
    // Hai lần chạy cho cùng một lỗi, nên chỉ còn thiếu toán tử Rust.
    assert(e.getMessage.contains("chạy hoàn toàn bằng Spark"))
    assert(e.getMessage.contains("DIVIDE_BY_ZERO"))
    assert(e.getMessage.contains("10 / (id - 1)"))
  }

  test("báo hỏng khi còn bộ nhớ Arrow chưa trả") {
    val allocator = ArrowUtils.rootAllocator.newChildAllocator("test rò rỉ", 0, Long.MaxValue)
    try {
      val buffer = allocator.buffer(64)
      try {
        val e = intercept[TestFailedDueToTimeoutException](checkCleanup(100.milliseconds))
        assert(e.getMessage.contains("bộ nhớ Arrow chưa trả hết"))
      } finally buffer.close()
    } finally allocator.close()
  }
}
