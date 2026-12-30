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

import org.apache.spark.sql.internal.SQLConf

/** Khoá sắp xếp sau khoá đầu chỉ báo lỗi khi Spark thật sự phải so tới nó. */
class SortErrorSuite extends NativeEngineTestBase {

  private val oneStage = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Chỉ dòng 57 có chuỗi không đổi được sang số, dòng này nằm ở partition đầu
    createData("sortdata",
      """select id, cast(id % 10 as int) as g,
        |  case when id = 57 then 'x' else cast(id % 7 as string) end as s
        |from range(200)""".stripMargin)
    createData("onerow", "select 1 as g, 'x' as s from range(1)", 1)
  }

  // Dùng sort by để không có bước chia khoảng, bước đó tính mọi khoá cho mọi dòng
  private def sorted(keys: String): String = s"select id, g, s from sortdata sort by $keys"

  test("khoá sau lỗi ở dòng không trùng khoá đứng trước thì không báo lỗi") {
    Seq(
      "id, cast(s as int)",
      "id desc, cast(s as int) desc",
      "g, id, cast(s as int)",
      "id, 10 / (id - 57)",
      "g nulls last, id desc, cast(s as int) nulls last"
    ).foreach(keys => checkNative(sorted(keys), ansi, oneStage))
  }

  test("partition chỉ có một dòng thì Spark không so nên không lỗi") {
    checkNative("select g, s from onerow sort by g, cast(s as int)", ansi, oneStage)
  }

  test("dòng lỗi trùng khoá đứng trước thì báo đúng lỗi của Spark") {
    Seq(
      "g, cast(s as int)",
      "g desc, cast(s as int) desc nulls first",
      "g, id div 200, cast(s as int)",
      "g, cast(s as int), id"
    ).foreach { keys =>
      checkNativeFails(sorted(keys), "CAST_INVALID_INPUT", ansi, oneStage)
    }
    checkNativeFails(sorted("g, 10 / (id - 57)"), "DIVIDE_BY_ZERO", ansi, oneStage)
  }

  test("khoá sau không lỗi dòng nào thì thứ tự giống Spark") {
    checkNative(sorted("g, cast(id as string) desc, cast(g as string)"), ansi, oneStage)
    checkNative(sorted("g, id * 3 desc"), ansi, oneStage)
    checkNative("select id, g, s from sortdata where id <> 57 sort by g, cast(s as int), id",
      ansi, oneStage)
  }

  test("khoá đầu lỗi thì vẫn báo ngay") {
    checkNativeFails(sorted("cast(s as int), g"), "CAST_INVALID_INPUT", ansi, oneStage)
  }
}
