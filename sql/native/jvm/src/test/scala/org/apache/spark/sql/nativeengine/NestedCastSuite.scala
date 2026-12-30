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

/** CAST của ARRAY, MAP, STRUCT phải giống Spark, gồm cả null lồng nhau và lỗi. */
class NestedCastSuite extends NativeEngineTestBase {

  // Dữ liệu sinh từ hash với id cố định nên lần nào cũng như nhau
  private def createNested(): Unit = createData("nested",
    """select id,
      |  if(id % 11 = 0, null, array(cast(hash(id) as int), null, cast(id as int))) as a,
      |  if(id % 7 = 0, null, map(cast(id as int), if(id % 3 = 0, null, id * 1000),
      |    cast(id + 1 as int), id)) as m,
      |  if(id % 5 = 0, null, named_struct(
      |    'x', if(id % 2 = 0, null, cast(id - 50 as decimal(20, 10)) / 1000000),
      |    'y', array(named_struct('d', date_add(date'2020-01-01', cast(id as int)),
      |      't', timestamp_seconds(id * 100000), 'b', id % 2 = 0)),
      |    'z', concat('s', id))) as s,
      |  if(id % 13 = 0, array(), array(cast(id % 100 as string), null, ' 7 ')) as t
      |from range(500)""".stripMargin)

  test("CAST giữa các kiểu lồng nhau") {
    createNested()
    withEachAnsiMode {
      checkNative("select cast(a as array<bigint>), cast(a as array<string>) from nested")
      checkNative("select cast(m as map<bigint, string>) from nested")
      checkNative("select cast(t as array<int>) from nested")
      checkNative("select cast(s as struct<p: string, q: " +
        "array<struct<d: string, t: string, b: int>>, r: binary>) from nested")
    }
  }

  test("CAST kiểu lồng nhau sang STRING") {
    createNested()
    Seq("true", "false").foreach { legacy =>
      withSQLConf("spark.sql.legacy.castComplexTypesToString.enabled" -> legacy) {
        withEachAnsiMode {
          checkNative("select cast(a as string), cast(m as string), cast(s as string), " +
            "cast(t as string), cast(array(a, null, a) as string) from nested")
          checkNative("select cast(named_struct('a', a, 'm', m) as string) from nested")
        }
      }
    }
  }

  test("lỗi ANSI của phần tử") {
    createData("bad", "select * from values (1, array('1', '2')), (2, null), " +
      "(3, array('4', 'x')) as t(id, a)", partitions = 1)
    checkNativeFails("select cast(a as array<int>) from bad where id = 3",
      "CAST_INVALID_INPUT", "spark.sql.ansi.enabled" -> "true")
    checkNative("select cast(a as array<int>) from bad", "spark.sql.ansi.enabled" -> "false")
  }

  test("trường hợp để Spark") {
    createNested()
    checkFallback("select try_cast(t as array<int>) from nested", FallbackReason.CAST)
    checkFallback("select cast(array(id / 3) as string) from nested", FallbackReason.CAST)
  }
}
