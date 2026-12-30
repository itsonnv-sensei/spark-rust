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

/** vector_sum và vector_avg phải giống Spark tới từng bit, kể cả thứ tự cộng số thực. */
class VectorAggregateSuite extends NativeEngineTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Có vector null, phần tử null, vô cực, NaN, số 0 âm và hai số lớn trái dấu
    createData("vectors", "select id, id % 5 as k, case " +
      "when id % 11 = 0 then null " +
      "when id % 13 = 0 then array(cast(null as float), 1.0f, 2.0f) " +
      "when id % 17 = 0 then array(cast('Infinity' as float), cast('NaN' as float), -0.0f) " +
      "when id % 19 = 0 then array(3.4e38f, -3.4e38f, 1.0f) " +
      "when id % 23 = 0 then array(-3.4e38f, 3.4e38f, 1.0f) " +
      "else cast(array(id / 7, -id / 3, 0.1D) as array<float>) end as f " +
      "from range(200)")
    createData("doubles", "select id, id % 5 as k, " +
      "array(cast(id as double) / 7, 1e300 * (id % 3), -0.0d) as d from range(200)")
    createData("empties", "select id % 3 as k, cast(array() as array<float>) as f from range(9)")
  }

  test("tổng và trung bình vector theo nhóm và không theo nhóm") {
    checkNative("select vector_sum(f), vector_avg(f) from vectors")
    checkNative("select k, vector_sum(f), vector_avg(f), count(*) from vectors group by k")
    checkNative("select vector_sum(d) from doubles")
    checkNative("select k, vector_sum(d) from doubles group by k")
  }

  test("nhóm không có vector nào và vector rỗng") {
    checkNative("select k, vector_sum(f), vector_avg(f) from empties group by k")
    checkNative("select vector_sum(f), vector_avg(f) from vectors where id % 11 = 0")
  }

  test("lệch số chiều báo đúng lỗi của Spark") {
    createData("mixed",
      "select if(id = 7, array(1.0f), array(1.0f, 2.0f)) as f from range(10)", partitions = 1)
    checkNativeFails("select vector_sum(f) from mixed", "VECTOR_DIMENSION_MISMATCH")
    checkNativeFails("select vector_avg(f) from mixed", "VECTOR_DIMENSION_MISMATCH")
  }
}
