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

/** json_value, json_query, json_exists, json_object và tuỳ chọn của from_json, to_json. */
class SqlJsonMoreSuite extends NativeEngineTestBase {

  private val documents = Seq(
    """{"a":1}""",
    """{"a":"x\ny","b":[1,2]}""",
    """{"a":{"b":1.50,"c":[-0,1e5,true,null]}}""",
    """{"a":null}""",
    """{"a":[{"b":1},{"c":2}]}""",
    """{"a":"12","a":"13"}""",
    """{"a":"2024-02-29"}""",
    """{"a":"khong phai so"}""",
    """{"a":1e400}""",
    """{"a":1} x""",
    """{"a":""",
    """[{"a":1}]""",
    "\"\\ud83d\\ude00\"",
    "12",
    "")

  override def beforeAll(): Unit = {
    super.beforeAll()
    val rows = documents.zipWithIndex.map { case (json, id) =>
      s"($id, unhex('${json.getBytes("UTF-8").map("%02x".format(_)).mkString}'))"
    } :+ s"(${documents.length}, null)"
    createData("docs",
      s"select id, cast(j as string) as j from values ${rows.mkString(", ")} as t(id, j)")
  }

  private val paths = Seq("$", "$.a", "$.a.b", "$.a.c[1]", "$.a[0]", "$['a']", "$.x", "$[0].a")

  test("json_value theo từng kiểu RETURNING và mệnh đề DEFAULT") {
    withEachAnsiMode {
      paths.foreach { path =>
        val p = path.replace("'", "\\'")
        checkNative(s"select id, json_value(j, '$p') from docs")
        Seq("int", "bigint", "double", "boolean", "date", "decimal(10,2)").foreach { kind =>
          checkNative(s"select id, json_value(j, '$p' returning $kind) from docs")
        }
      }
      checkNative("select id, json_value(j, '$.a' returning int " +
        "default -1 on empty default -2 on error) from docs")
      checkNative("select id, json_value(j, '$.a' default 'thieu' on empty) from docs")
    }
  }

  test("json_value báo lỗi khi có ERROR ON EMPTY hoặc ERROR ON ERROR") {
    withEachAnsiMode {
      checkNativeFails("select json_value(j, '$.x' error on empty) from docs where id = 0",
        "")
      checkNativeFails(
        "select json_value(j, '$.a' returning int error on error) from docs where id = 7",
        "")
      checkNativeFails("select json_value(j, '$.a' error on error) from docs where id = 10", "")
    }
  }

  test("json_query với WRAPPER, QUOTES, ON EMPTY và ON ERROR") {
    paths.foreach { path =>
      val p = path.replace("'", "\\'")
      Seq("", "with array wrapper", "with conditional array wrapper", "omit quotes",
        "empty array on empty empty object on error").foreach { clause =>
        checkNative(s"select id, json_query(j, '$p' $clause) from docs")
      }
    }
    checkNativeFails("select json_query(j, '$.x' error on empty) from docs where id = 0", "")
    checkNativeFails("select json_query(j, '$.a' error on error) from docs where id = 10", "")
  }

  test("json_exists kể cả đường dẫn có ký tự đại diện") {
    val wildcards = Seq("$.a[*]", "$.*", "$.a.*.b", "$[*].a", "$.a[*].c", "$.a[1]")
    (paths ++ wildcards).foreach { path =>
      val p = path.replace("'", "\\'")
      Seq("", "true on error", "unknown on error").foreach { clause =>
        checkNative(s"select id, json_exists(j, '$p' $clause) from docs")
      }
    }
    checkNativeFails("select json_exists(j, '$.a' error on error) from docs where id = 10", "")
  }

  test("json_object với NULL ON NULL và ABSENT ON NULL") {
    createData("members", "select id, if(id % 3 = 0, null, cast(id as int)) as i, " +
      "if(id % 4 = 0, null, concat('a\"', cast(id as string), '\\n')) as s, " +
      "id % 2 = 0 as b, cast(id as double) / 7 as d, cast(id as decimal(12,3)) as m, " +
      "date_add(date'2024-01-01', cast(id as int)) as t from range(50)")
    Seq("", "absent on null").foreach { clause =>
      checkNative("select id, json_object('i' value i, 's' value s, 'b' value b, " +
        s"'d' value d, 'm' value m, 't' value t $clause) from members")
    }
    checkNative("select json_object('mang' value json_array(i, s), 'i' value i) from members")
  }

  test("from_json với tuỳ chọn không đổi kết quả chạy bằng Rust") {
    checkNative("select id, from_json(j, 'a int', map('mode', 'PERMISSIVE')) from docs")
    checkNative("select id, from_json(j, 'a int', " +
      "map('columnNameOfCorruptRecord', 'hong')) from docs")
    createData("valid", """select '{"a":1}' as j from range(3)""")
    checkNative("select from_json(j, 'a int', map('mode', 'FAILFAST')) from valid")
  }

  test("to_json với ignoreNullFields và timeZone") {
    createData("structs", "select if(id % 2 = 0, null, id) as a, " +
      "timestamp_seconds(id * 100000) as t from range(20)")
    Seq("true", "false").foreach { ignore =>
      checkNative("select to_json(struct(a, t), " +
        s"map('ignoreNullFields', '$ignore', 'timeZone', 'Asia/Ho_Chi_Minh')) from structs")
    }
    checkNative("select to_json(struct(t), map('timestampFormat', 'yyyy')) from structs")
  }
}
