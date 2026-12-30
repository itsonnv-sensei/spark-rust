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

/** Hàm trên BINARY, ilike, jaro_winkler_similarity và version. */
class BinaryTextSuite extends NativeEngineTestBase {

  private val noFolding = SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
    "org.apache.spark.sql.catalyst.optimizer.ConstantFolding"

  private def data(): Unit = createData("bin_t",
    """select * from values
      |  (X'', X'', 0, 0), (X'537061726b2053514c', X'5370', 5, 3),
      |  (X'537061726b2053514c', X'514c', -3, -1), (X'aabb', X'1122', 1, 5),
      |  (X'ff00', X'', 2147483647, 2), (X'61', X'6162', -2147483648, 2147483647),
      |  (cast(null as binary), X'61', 1, 1), (X'61', cast(null as binary), null, null)
      |  as t(a, b, p, n)""".stripMargin)

  test("so khớp, cắt, thay và đảo BINARY") {
    data()
    checkNative("select contains(a, b), startswith(a, b), endswith(a, b), reverse(a) from bin_t")
    checkNative("select substring(a, p), substring(a, p, n), left(a, n) from bin_t")
    checkNative("select overlay(a placing b from p), overlay(a placing b from p for n) from bin_t")
  }

  test("đệm BINARY") {
    data()
    checkNative("select lpad(a, n % 20), rpad(a, n % 20), lpad(a, n % 20, b), " +
      "rpad(a, n % 20, b) from bin_t")
  }

  test("ilike khi chưa gộp hằng") {
    createData("str_t", "select * from values ('Spark'), ('\\\\abc'), ('%A/b'), (null) as t(s)")
    checkNative("select s ilike '_PARK', s ilike '/%a//B' escape '/' from str_t", noFolding)
  }

  test("jaro_winkler_similarity") {
    createData("jw_t",
      """select * from values ('MARTHA', 'MARHTA'), ('kitten', 'sitting'), ('', ''), ('a', ''),
        |  ('ABC', 'XYZ'), ('Việt 😀', 'Viet 😀'), (null, 'a') as t(a, b)""".stripMargin)
    checkNative("select jaro_winkler_similarity(a, b) from jw_t")
  }

  test("version là hằng") {
    createData("one_t", "select id from range(3)")
    checkNative("select id, version() from one_t", noFolding)
  }
}
