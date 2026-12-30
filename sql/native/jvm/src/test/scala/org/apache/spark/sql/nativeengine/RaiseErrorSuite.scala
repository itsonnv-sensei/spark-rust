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

/** raise_error và assert_true. */
class RaiseErrorSuite extends NativeEngineTestBase {

  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("numbers", "select id, concat('dòng ', id) as name from range(20)")
  }

  test("chỉ dòng vào nhánh raise_error mới lỗi") {
    checkNative("select if(id < 100, id, raise_error(name)) from numbers")
    checkNative("select assert_true(id >= 0) from numbers")
  }

  test("raise_error báo đúng lỗi của Spark") {
    checkNativeFails(
      "select case when id = 7 then raise_error(name) else id end from numbers",
      "USER_RAISED_EXCEPTION", noAqe)
    checkNativeFails(
      "select assert_true(id != 3, name) from numbers",
      "USER_RAISED_EXCEPTION", noAqe)
    checkNativeFails(
      "select raise_error('hỏng') from numbers where id = 5",
      "USER_RAISED_EXCEPTION", noAqe)
  }
}
