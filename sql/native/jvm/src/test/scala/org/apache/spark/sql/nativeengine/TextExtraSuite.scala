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

import scala.util.Random

/** mask phải giống Spark trên mọi loại ký tự. */
class TextExtraSuite extends NativeEngineTestBase {
  import testImplicits._

  private def createStrings(): Unit = {
    val random = new Random(42)
    // Cả ký tự ngoài mặt phẳng cơ bản và ký tự chưa được gán
    def codePoint(): Int = {
      val value = random.nextInt(4) match {
        case 0 => random.nextInt(128)
        case 1 => random.nextInt(0x3000)
        case 2 => random.nextInt(0xD800)
        case _ => 0x10000 + random.nextInt(0x20000)
      }
      value
    }
    val values = Seq.fill(2000) {
      val text = new java.lang.StringBuilder
      Seq.fill(random.nextInt(12))(codePoint()).foreach(text.appendCodePoint(_))
      text.toString
    } ++ Seq("AbCD123-@$#", "", null)
    values.toDF("s").createOrReplaceTempView("strings")
  }

  test("mask với ký tự thay mặc định và tự chọn") {
    createStrings()
    checkNative("select s, mask(s), mask(s, 'Q'), mask(s, 'Q', 'q', 'd', 'o') from strings")
    checkNative("select mask(s, null, null, null, '*'), mask(s, 'Đ', null, '𠀀') from strings")
  }

  test("mask giữ byte sai UTF-8 như Spark") {
    createData("bytes", "select cast(b as string) as s from values " +
      "(x'41FF62'), (x'EDA080'), (x'F08041'), (x'E180C3A9'), (x'C0AF31') as t(b)")
    checkNative("select mask(s), mask(s, 'X', 'x', 'n', '*') from bytes")
  }

  test("mọi ký tự thay là null thì giữ nguyên chuỗi") {
    createData("one", "select 'aB1' as s")
    checkNative("select mask(s, null, null, null, null) from one")
  }
}
