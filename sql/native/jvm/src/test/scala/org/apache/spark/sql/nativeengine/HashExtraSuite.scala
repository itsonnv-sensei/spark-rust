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

/** xxh3_64 và xxh3_128 phải giống Spark ở mọi nhánh độ dài. */
class HashExtraSuite extends NativeEngineTestBase {

  test("xxh3 với mọi độ dài tới hơn một khối") {
    createData("bytes",
      "select id, unhex(substring(repeat(sha2(cast(id as string), 512), 40), 1, " +
        "cast(id * 2 as int))) as b from range(0, 2400)")
    checkNative("select id, xxh3_64(b), xxh3_128(b) from bytes")
  }

  test("xxh3 với chuỗi và null") {
    createData("words",
      "select * from values ('Spark'), (''), ('é'), (cast(null as string)) as t(s)")
    checkNative("select s, xxh3_64(s), xxh3_128(s) from words")
  }
}
