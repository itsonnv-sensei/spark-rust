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

import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{IntegerType, StructField, StructType, VariantType}
import org.apache.spark.unsafe.types.VariantVal

/** variant_explode, canonicalize_variant và CAST ARRAY sang VARIANT. */
class VariantMoreSuite extends NativeEngineTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("variants",
      """select id, parse_json(j) as v from values
        |  (1, '{"tên": "Huy", "a b": [1, 2.50, null], "x": {"y": {}, "z": []}}'),
        |  (2, '[1, "hai", {"ba": 3.0}, [], null]'),
        |  (3, '{}'), (4, '[]'), (5, 'null'), (6, '7'),
        |  (7, cast(null as string)),
        |  (8, '{"a\'b": 1, "1a": -0.0, "": true}')
        |  as t(id, j)""".stripMargin)
  }

  test("variant_explode và variant_explode_outer") {
    Seq("variant_explode", "variant_explode_outer").foreach { name =>
      checkNative(s"select id, e.* from variants, lateral $name(v) e")
      checkNative(s"select id, e.* from variants, lateral $name(v, true) e")
    }
  }

  test("CAST ARRAY sang VARIANT") {
    checkNative(
      """select cast(array(id, null, id * 10) as variant),
        |  cast(array(array(cast(id as decimal(10, 2))), array()) as variant)
        |from variants""".stripMargin)
  }

  test("VARIANT hỏng báo đúng lỗi của Spark") {
    // Object khai một trường nhưng không có dữ liệu
    val broken = new VariantVal(Array[Byte](2, 1), Array[Byte](1, 0, 0))
    val rows = spark.sparkContext.parallelize(Seq(Row(1, broken)), 1)
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("v", VariantType)))
    spark.createDataFrame(rows, schema).createOrReplaceTempView("broken")
    checkNativeFails("select id, e.pos from broken, lateral variant_explode(v) e",
      "MALFORMED_VARIANT", "spark.sql.adaptive.enabled" -> "false")
  }
}
