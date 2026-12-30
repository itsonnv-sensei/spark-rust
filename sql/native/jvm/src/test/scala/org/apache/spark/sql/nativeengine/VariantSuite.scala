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

class VariantSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("variant_data",
      """select id
        |  , case id % 6
        |      when 0 then null
        |      when 1 then 'null'
        |      when 2 then concat('{"a":', id, ',"b":[1,null,"x"],"c":{"d":1.5}}')
        |      when 3 then concat('[', id, ', 2.5e3, true, null]')
        |      when 4 then concat('"s', id, '"')
        |      else concat('{"z":null,"a":[', id, ']}')
        |    end as j
        |  , case id % 4 when 0 then '$.a' when 1 then '$.c' when 2 then '$[1]' end as p
        |from range(240)""".stripMargin)
  }

  test("parse_json, try_parse_json và các hàm kiểm tra") {
    checkNative(
      """select id
        |  , parse_json(j)
        |  , try_parse_json(j)
        |  , try_parse_json(substring(j, 1, 3))
        |  , is_variant_null(parse_json(j))
        |  , is_valid_variant(parse_json(j))
        |  , schema_of_variant(parse_json(j))
        |from variant_data""".stripMargin)
  }

  test("to_json của VARIANT") {
    // Trước Java 19 Spark viết số thực khác nên phần này do Spark chạy
    assume(Runtime.version().feature() >= 19)
    checkNative("select to_json(parse_json(j)) from variant_data")
  }

  test("các bản try của insert, set và array_append") {
    checkNative(
      """select id
        |  , try_variant_insert(parse_json(j), '$.a', id)
        |  , try_variant_insert(parse_json(j), '$.n.m', 'x')
        |  , try_variant_insert(parse_json(j), p, id)
        |  , try_variant_set(parse_json(j), '$.a', to_variant_object(named_struct('k', id)))
        |  , try_variant_set(parse_json(j), '$[6]', array(id, null))
        |  , try_variant_set(parse_json(j), p, parse_json(j), false)
        |  , try_variant_array_append(parse_json(j), '$.b', cast(id as decimal(10, 2)))
        |  , try_variant_array_append(parse_json(j), '$', id)
        |from variant_data""".stripMargin)
  }

  test("insert, set và array_append trên object") {
    checkNative(
      """select variant_insert(parse_json(j), '$.q', id)
        |  , variant_set(parse_json(j), '$.a', 'y')
        |  , variant_set(parse_json(j), '$.b[5]', true)
        |  , variant_array_append(parse_json(j), '$.b', id)
        |from variant_data
        |where id % 6 = 2""".stripMargin)
  }

  test("delete, pick và strip_nulls") {
    checkNative(
      """select id
        |  , variant_delete(parse_json(j), '$.a')
        |  , variant_delete(parse_json(j), cast(null as string), p, '$.b[0]')
        |  , variant_delete(parse_json(j), p)
        |  , variant_pick(parse_json(j), '$.a', '$.c.d')
        |  , variant_pick(parse_json(j), p, '$[0]')
        |  , variant_pick(parse_json(j), p)
        |  , variant_strip_nulls(parse_json(j))
        |  , variant_strip_nulls(parse_json(j), false)
        |from variant_data""".stripMargin)
  }

  test("to_variant_object, variant_from_arrays và variant_from_entries") {
    checkNative(
      """select to_variant_object(named_struct(
        |      'i', cast(id as int)
        |    , 's', j
        |    , 'b', cast(j as binary)
        |    , 'd', cast(id as decimal(20, 4))
        |    , 'f', cast(id as double)
        |    , 'dt', date_add(date'2020-01-01', cast(id as int))
        |    , 'ts', timestamp_seconds(id)
        |    , 'ntz', timestamp_ntz'2020-01-01 01:02:03.5'
        |    , 'arr', array(id, null)
        |    , 'm', map('k', id)
        |    , 'v', parse_json(j)))
        |  , to_variant_object(array(parse_json(j), null))
        |  , variant_from_arrays(array('b', 'a'), array(j, p))
        |  , variant_from_entries(array(
        |      named_struct('k', 'z', 'v', id)
        |    , if(id % 5 = 0, null, named_struct('k', 'y', 'v', id))))
        |from variant_data""".stripMargin)
  }

  test("lỗi của các hàm VARIANT") {
    checkNativeFails(
      "select parse_json(substring(j, 1, 3)) from variant_data where id = 2",
      "MALFORMED_RECORD_IN_PARSING")
    checkNativeFails(
      "select variant_insert(parse_json(j), '$.a', 1) from variant_data where id = 2",
      "VARIANT_DUPLICATE_KEY")
    checkNativeFails(
      "select variant_set(parse_json(j), '$.a.x', 1) from variant_data where id = 2",
      "VARIANT_PATH_TYPE_MISMATCH")
    checkNativeFails(
      "select variant_delete(parse_json(j), concat('x', p)) from variant_data where id = 2",
      "INVALID_VARIANT_PATH")
    checkNativeFails(
      """select variant_from_arrays(array('a', substring(j, 3, 1)), array(1, 2))
        |from variant_data
        |where id = 2""".stripMargin,
      "VARIANT_DUPLICATE_KEY")
  }
}
