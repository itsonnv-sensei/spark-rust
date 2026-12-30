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

/** initcap phải giống Spark từng byte. */
class InitCapSuite extends NativeEngineTestBase {

  private val texts = Seq("", " ", "sPark sql", "a1B  c-D", "x_y.z's", "ΣΑΣ ΟΔΟΣ", "ΑΣ'Α Σ",
    "İSTANBUL aİ", "ǅǆǇ ǉ", "ß ﬁn ŉo և", "ᾀ ᾼ ᾲ ᾷ", "აბგ ᲐᲑᲒ", "ǰ ΐ ẖ", "éCOLE Été",
    "a\tb\nc", "😀a 𐐨B", "ɷ ꭋ", "꟏a ꟎B", "Σ\u0378Σ", "AΣ\ua7ddΣ")

  test("initcap trên ASCII và ngoài ASCII") {
    val strings = texts.map(t => s"'${t.replace("'", "\\'")}'")
    val invalid = Seq("ff", "61c3", "c32061", "eda080", "f0808061")
      .map(hex => s"cast(X'$hex' as string)")
    val values = (strings ++ invalid :+ "cast(null as string)").map(v => s"($v)").mkString(", ")
    createData("words", s"select * from values $values as t(s)")
    checkNative("select s, initcap(s) from words")
  }

  test("initcap trên mọi mã ký tự của mặt phẳng cơ bản và một phần mặt phẳng phụ") {
    createData("codes",
      "select id, concat(chr(65), decode(unhex(lpad(hex(id), 8, '0')), 'UTF-32')) as c " +
        "from range(0, 131072) where id < 55296 or id > 57343")
    checkNative("select id, initcap(c), initcap(concat(c, ' ', c, 'Σ')) from codes")
  }
}
