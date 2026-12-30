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


/** to_number, try_to_number và to_char phải giống Spark. */
class NumberFormatSuite extends NativeEngineTestBase {
  import testImplicits._

  private val formats = Seq("999", "000", "99,999", "000,000.00", "$99.99", "99D9S", "S999.99",
    "MI9999", "9999MI", "99G999PR", "$0,000.00PR", "99999999999999999999.999999999")

  // Ghép ngẫu nhiên các ký tự dễ gặp, gồm khoảng trắng và chữ số Unicode
  private def createStrings(): Unit = {
    val random = new Random(42)
    val pieces = Seq("0", "1", "2", "9", ",", ".", "$", "+", "-", "<", ">", " ", "\t",
      "\u0663", "\uff15", "\u3000", "\u00a0", "a")
    val values = Seq.fill(3000) {
      Seq.fill(random.nextInt(9))(pieces(random.nextInt(pieces.length))).mkString
    } ++ Seq("454", "454.00", "12,454", "$78.12", "12,454.8-", "<12>", "", null)
    values.toDF("s").createOrReplaceTempView("strings")
  }

  private def createNumbers(): Unit = {
    val random = new Random(7)
    val values = Seq.fill(2000) {
      val unscaled = BigInt(random.nextInt(60), random)
      BigDecimal(if (random.nextBoolean()) unscaled else -unscaled, 6)
    } ++ Seq(BigDecimal(0), BigDecimal("0.5"), BigDecimal("-0.000001"), null)
    values.toDF("d").selectExpr("cast(d as decimal(24, 6)) as d")
      .createOrReplaceTempView("numbers")
  }

  test("try_to_number trên chuỗi ngẫu nhiên") {
    createStrings()
    formats.foreach(f => checkNative(s"select s, try_to_number(s, '$f') from strings"))
  }

  test("to_number đọc đúng và báo đúng lỗi") {
    createData("good", "select * from values ('12,454'), ('1'), (null) as t(s)")
    withEachAnsiMode {
      checkNative("select to_number(s, '99,999') from good")
    }
    createData("bad", "select * from values (1, '12'), (2, 'x') as t(id, s)", partitions = 1)
    checkNativeFails("select to_number(s, '99') from bad where id = 2",
      "INVALID_FORMAT.MISMATCH_INPUT")
  }

  test("to_char và to_varchar trên DECIMAL, số nguyên và số thực") {
    createNumbers()
    formats.foreach { f =>
      checkNative(s"select d, to_char(d, '$f'), to_varchar(d, '$f') from numbers")
    }
    createData("ints", "select cast(id - 500 as int) as i, id / 7 as f from range(1000)")
    checkNative("select to_char(i, '999'), to_char(f, '999.99') from ints")
    checkNative("select to_char(d, '999') from numbers",
      "spark.sql.legacy.toCharFormatZeroAsBlank" -> "true")
  }

  test("mẫu không có chữ số trước dấu thập phân thì để Spark") {
    createData("dot", "select '.12' as s")
    checkFallback("select to_number(s, '.99') from dot", FallbackReason.EXPRESSION)
  }
}
