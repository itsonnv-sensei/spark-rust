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

/** max_by, min_by k giá trị và collect_union phải giống Spark, kể cả thứ tự phần tử. */
class AggregateExtraSuite extends NativeEngineTestBase {

  // Khoá thứ tự o khác nhau từng dòng nên kết quả không phụ thuộc thứ tự gộp
  private def createRows(): Unit = createData("top_rows",
    """select cast(id % 5 as int) as g,
      |  if(id % 7 = 0, null, cast(id * 37 % 101 as int)) as o,
      |  if(id % 11 = 0, null, concat('v', id)) as s,
      |  if(id % 13 = 0, cast('NaN' as double), cast(id as double) / 3) as d,
      |  cast(id * 37 % 101 as decimal(30, 2)) as m,
      |  array(cast(id % 9 as int), null, cast(id % 4 as int)) as a,
      |  named_struct('x', id, 'y', concat('s', id)) as r
      |from range(100)""".stripMargin)

  test("max_by và min_by với k giá trị") {
    createRows()
    Seq("max_by", "min_by").foreach { function =>
      Seq(1, 3, 50).foreach { k =>
        checkNative(s"select g, $function(s, o, $k), $function(d, o, $k), " +
          s"$function(a, o, $k), $function(r, o, $k) from top_rows group by g")
        checkNative(s"select $function(s, m, $k), $function(m, s, $k) from top_rows")
      }
    }
  }

  test("max_by k giá trị khi mọi khoá null hoặc không có dòng") {
    createRows()
    val off = "spark.sql.adaptive.enabled" -> "false"
    checkNative("select max_by(s, o, 3) from top_rows where o is null", off)
    checkNative("select min_by(s, o, 3) from top_rows where g > 100", off)
    checkNative("select g, max_by(s, o, 3) from top_rows where o is null group by g", off)
  }

  test("k quá lớn thì để Spark") {
    createRows()
    checkPartlyNative("select max_by(s, o, 20000) from top_rows", FallbackReason.EXPRESSION)
  }

  test("collect_union giữ đúng thứ tự tập của Spark") {
    createData("union_rows",
      """select cast(id % 4 as int) as g,
        |  if(id % 10 = 0, null, array(cast(id % 23 as int), null, cast(id % 31 as int))) as i,
        |  array(cast(id % 17 as string), cast(id % 29 as string)) as s,
        |  array(cast(id % 7 as double), cast('-0.0' as double), cast('NaN' as double)) as d,
        |  array(cast(cast(id % 5 as string) as binary)) as b
        |from range(200)""".stripMargin)
    checkNative("select g, collect_union(i), collect_union(s), collect_union(d) " +
      "from union_rows group by g")
    checkNative("select collect_union(i), collect_union(s) from union_rows")
    checkNative("select collect_union(i) from union_rows where g > 100",
      "spark.sql.adaptive.enabled" -> "false")
    checkPartlyNative("select collect_union(b) from union_rows", FallbackReason.DATA_TYPE)
  }
}
