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

/** Hàm vector_* so từng bit với Spark, kể cả vectơ dài hơn một khối 8 phần tử. */
class VectorSuite extends NativeEngineTestBase {

  private def data(): Unit = createData("vec_t",
    """select id,
      |  transform(sequence(1, n), i -> cast(sin(i * id) * 1000 / 7 as float)) as a,
      |  transform(sequence(1, n), i -> cast(cos(i + id) / 3 as float)) as b
      |from values (1, 1), (2, 7), (3, 8), (4, 9), (5, 16), (6, 35) as t(id, n)
      |union all
      |select * from values
      |  (7, cast(array() as array<float>), cast(array() as array<float>)),
      |  (8, array(0f, 0f), array(1f, 2f)), (9, array(1f, null), array(1f, 2f)),
      |  (10, array(float('nan'), 1f), array(float('inf'), 2f)),
      |  (11, null, array(1f)), (12, array(1f), array(1f, 2f))""".stripMargin)

  test("hai vectơ") {
    data()
    checkNative("select vector_inner_product(a, b), vector_cosine_similarity(a, b), " +
      "vector_l2_distance(a, b) from vec_t where id < 12")
    checkNativeFails("select vector_inner_product(a, b) from vec_t where id = 12", "")
  }

  test("chuẩn và chuẩn hoá") {
    data()
    Seq("1.0f", "2.0f", "float('inf')").foreach { degree =>
      checkNative(s"select vector_norm(a, $degree), vector_normalize(a, $degree) from vec_t")
    }
    checkNativeFails("select vector_norm(a, 3.0f) from vec_t where id = 2", "")
  }
}
