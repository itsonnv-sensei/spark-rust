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

import org.apache.spark.sql.execution.ProjectExec

/** Chuỗi có collation phải giống Spark, phần so theo byte sẽ sai thì Spark chạy. */
class NativeCollationSuite extends NativeEngineTestBase {

  // l, r là UTF8_LCASE, t, u là BINARY_RTRIM, v, w là LCASE_RTRIM, i là ICU
  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("coll",
      """select id,
        |  a collate utf8_lcase l, b collate utf8_lcase r,
        |  a collate utf8_binary_rtrim t, b collate utf8_binary_rtrim u,
        |  a collate utf8_lcase_rtrim v, b collate utf8_lcase_rtrim w,
        |  a collate unicode_ci i
        |from values
        |  (1, 'Abc', 'abc'), (2, 'abc  ', 'ABC'), (3, '', ' '), (4, 'xBxbx', 'b'),
        |  (5, 'aaaaa', 'AA'), (6, 'a.b.c', '. '), (7, null, 'a'), (8, 'a', null),
        |  (9, 'ÉCOLE', 'école'), (10, 'İstanbul', 'i̇stanbul'), (11, 'ΣΑΣ', 'σας'),
        |  (12, 'ab', 'AC  '), (13, 'Đường Phố ĐƯỜNG', 'đường'), (14, 'aÉbéc  ', 'É'),
        |  (15, 'K1Kk', 'k'), (16, 'İi̇İ', 'İ'), (17, 'xi̇y', 'İ'), (18, 'aİb', 'i')
        |as data(id, a, b)""".stripMargin)
  }

  test("cột, hằng, null và chọn giá trị giữ nguyên collation") {
    checkNative(
      """select id, l, coalesce(l, r), if(id > 3, l, r),
        |  case when l is null then r else l end, collation(l), l collate utf8_binary_rtrim,
        |  cast(l as string), array(l, r)[1], named_struct('x', t).x, isnull(i)
        |from coll""".stripMargin)
  }

  test("so sánh và IN theo khoá collation") {
    Seq(("l", "r"), ("t", "u"), ("v", "w")).foreach { case (x, y) =>
      checkNative(
        s"""select id, $x = $y, $x <=> $y, $x < $y, $x <= $y, $x > $y, $x >= $y,
           |  $x = 'ABC', $x in ('ABC', 'école', null), $x in ($y, 'a')
           |from coll""".stripMargin)
      checkNative(s"select id from coll where $x = $y")
    }
    checkNative(
      """select id, l in ('a0','a1','a2','a3','a4','a5','a6','a7','a8','a9','ABC','aa')
        |from coll""".stripMargin)
  }

  test("hàm chuỗi trên collation LCASE và RTRIM") {
    Seq(("l", "r"), ("t", "u"), ("v", "w")).foreach { case (x, y) =>
      checkNative(
        s"""select id, lower($x), upper($x), contains($x, $y), startswith($x, $y),
           |  endswith($x, $y), instr($x, $y), replace($x, $y, 'Z'),
           |  substring_index($x, $y, 2), substring_index($x, $y, -2)
           |from coll""".stripMargin)
    }
  }

  test("biểu thức chưa hỗ trợ collation chạy bằng Spark") {
    Seq(
      "map(l, 1)", "i = 'abc'", "contains(i, 'a')", "upper(i)", "array(l) = array(r)",
      "concat(i, i)", "greatest(i, i)", "trim(both 'b' from i)").foreach { expression =>
      checkFallback(s"select $expression from coll", FallbackReason.COLLATION)
    }
  }

  test("JVM tính thay biểu thức chưa hỗ trợ vẫn giữ đúng kiểu collation") {
    checkNative(
      "select id, greatest(l, r) = 'abc', trim(v) = w, hash(l), i = 'abc' from coll",
      NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key -> "true")
  }

  test("gom nhóm, xếp và window theo khoá collation chạy bằng Rust") {
    Seq(
      "select upper(l), count(*) from coll group by l",
      "select l, id from coll order by l, id",
      "select id, rank() over (partition by l order by id) from coll",
      "select l, id from coll where id > 0 order by t, id").foreach(checkNative(_))
  }

  test("gom nhóm theo collation ICU và hàm gộp so chuỗi do Spark làm") {
    // Phần chọn cột bên dưới vẫn được chạy bằng Rust
    Seq(
      "select i, count(*) from coll group by i",
      "select distinct i from coll",
      "select min(i), max(i) from coll",
      "select max_by(id, i) from coll",
      "select collect_set(i) from coll",
      "select approx_count_distinct(l) from coll",
      "select i, id from coll order by i, id",
      "select id, rank() over (partition by i order by id) from coll",
      "select id, collect_set(l) over () from coll").foreach { query =>
      val (_, plan) = compare(query, Nil)
      assert(fallbacks(plan).exists(_.reason == FallbackReason.COLLATION), s"$query\n$plan")
      val rust = nativePlans(plan).collect { case native: NativeExec => native.operators }
      assert(rust.flatten.forall(_.isInstanceOf[ProjectExec]), s"$query\n$plan")
    }
  }

  test("sắp xếp và chia partition theo collation ICU trên đoạn Rust vẫn do Spark làm") {
    checkPartlyNative(
      "select i, id from coll where id > 0 order by i, id", FallbackReason.COLLATION)
    checkPartlyNative(
      "select /*+ repartition(3, i) */ i, id from coll where id > 0", FallbackReason.COLLATION)
  }

  test("join dùng khoá collation do Spark thêm vào") {
    checkNative("select a.id, b.id from coll a join coll b on a.l = b.r")
    checkNative("select a.id, b.id from coll a join coll b on a.t = b.u")
  }

  test("đọc bảng Parquet có cột collation") {
    withTable("coll_parquet") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        sql("create table coll_parquet using parquet as select id, l from coll")
      }
      checkNative("select id, l from coll_parquet")
    }
  }
}
