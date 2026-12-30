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

/** Gom nhóm, DISTINCT và chia partition theo khoá MAP phải giống Spark. */
class MapKeySuite extends NativeEngineTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Cùng cặp nhưng khác thứ tự, giá trị null và 0, MAP null và MAP rỗng
    createData("maps",
      """select id, case cast(id % 8 as int)
        |  when 0 then map('b', 2, 'a', 1)
        |  when 1 then map('a', 1, 'b', 2)
        |  when 2 then map('a', cast(null as int))
        |  when 3 then map('a', 0)
        |  when 4 then cast(null as map<string, int>)
        |  when 5 then map_from_arrays(cast(array() as array<string>), cast(array() as array<int>))
        |  when 6 then map('a', 1)
        |  else map('c', cast(id % 3 as int), 'a', cast(null as int))
        |end as m
        |from range(400)""".stripMargin)
  }

  test("GROUP BY theo MAP") {
    checkNative("select m, count(*), sum(id), min(id), max(id) from maps group by m")
    checkNative("select m from maps group by m")
    checkNative("select m, id % 2 as k, count(*) from maps group by m, id % 2")
  }

  test("DISTINCT trên đối số MAP") {
    checkNative("select count(distinct m) from maps")
    checkNative("select id % 3, count(distinct m) from maps group by id % 3")
    checkNative("select m, count(distinct id % 5), sum(id) from maps group by m")
  }

  test("giá trị null kiểu nguyên thuỷ đọc thành 0, kiểu đối tượng giữ null") {
    val values = Seq(
      ("boolean", "false"),
      ("tinyint", "0"),
      ("smallint", "0"),
      ("bigint", "0"),
      ("date", "'1970-01-01'"),
      ("timestamp", "'1970-01-01 00:00:00'"),
      ("decimal(10, 2)", "0"),
      ("string", "''"))
    values.foreach { case (name, zero) =>
      createData("typed",
        s"""select id, map('k', if(id % 2 = 0, cast(null as $name), cast($zero as $name))) as m
           |from range(40)""".stripMargin)
      withClue(name) {
        checkNative("select m, count(*) from typed group by m")
      }
    }
  }

  test("giá trị số thực được chuẩn hoá trước khi gom") {
    createData("floats",
      """select id, map('a', case cast(id % 5 as int)
        |  when 0 then cast('NaN' as double)
        |  when 1 then cast('-0.0' as double)
        |  when 2 then cast('0.0' as double)
        |  when 3 then cast(null as double)
        |  else cast(1.5 as double) end) as m
        |from range(200)""".stripMargin)
    checkNative("select m, count(*), sum(id) from floats group by m")
    checkNative("select m from floats group by m")
  }

  test("giá trị STRUCT giữ null bên trong") {
    createData("structs",
      """select id, map(cast(id % 2 as int),
        |  named_struct('x', cast(id % 3 as int), 'y', cast(null as string))) as m
        |from range(100)""".stripMargin)
    checkNative("select m, count(*) from structs group by m")
  }

  test("chia partition theo MAP đúng partition của Spark") {
    checkNative(
      "select spark_partition_id(), id from (select /*+ repartition(4, m) */ id, m from maps)")
  }

  test("khoá MAP có khoá số thực để Spark gộp") {
    createData("floatKeys",
      "select id, map(cast(id % 4 as double), cast(id % 2 as int)) as m from range(100)")
    checkPartlyNative(
      "select m, count(*) from floatKeys group by m", FallbackReason.EXPRESSION)
  }

  test("MAP lồng trong MAP để Spark gộp") {
    createData("nested",
      "select id, map('a', map('b', cast(id % 3 as int))) as m from range(60)")
    val (_, plan) = compare("select m, count(*) from nested group by m", Nil)
    assert(fallbacks(plan).exists(_.reason == FallbackReason.DATA_TYPE))
  }
}
