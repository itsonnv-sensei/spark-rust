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

/** Gom nhóm, sắp xếp, window và chia partition theo chuỗi có collation. */
class CollationKeySuite extends NativeEngineTestBase {

  private val collations = Seq("utf8_lcase", "utf8_binary_rtrim", "utf8_lcase_rtrim")

  private val texts = Seq("abc", "ABC", "AbC ", "abc  ", "Việt Nam", "VIỆT NAM", "việt nam ",
    "Đà Nẵng", "đà nẵng", "İ", "i\u0307", "I", "i", "Σ", "σ", "ς", "", " ", "a", "B", "b ")

  private val rows = (texts ++ texts.reverse).map(t => s"'$t'") ++ Seq("null", "null")

  /** `one` có một partition để chuỗi đại diện của nhóm cố định, `many` có ba partition. */
  private def withData(f: => Unit): Unit = collations.foreach { collation =>
    val values = rows.zipWithIndex.map { case (v, i) => s"($i, $v)" }.mkString(", ")
    val query = s"select id, id % 3 as g, v collate $collation as c, v as s " +
      s"from values $values as t(id, v)"
    createData("one", query, partitions = 1)
    createData("many", query)
    withClue(s"$collation: ")(f)
  }

  test("sắp xếp theo khoá collation") {
    withData {
      checkNative("select id, c from many where id >= 0 order by c, id")
      checkNative("select id, c from many where id >= 0 order by c desc nulls first, id desc")
      checkNative("select id, c from one where id >= 0 order by c")
      checkNative("select id, c from one where id >= 0 order by c desc, g")
      checkNative("select id, c from many sort by c, id")
    }
  }

  test("lấy dòng đầu sau khi sắp") {
    withData {
      checkNative("select id, c from one where id >= 0 order by c limit 5")
      checkNative("select id, c from many where id >= 0 order by c, id limit 7")
      checkNative("select c, count(*) from one group by c order by c limit 4")
    }
  }

  test("chia partition theo băm giống Spark từng dòng") {
    withData {
      Seq("c", "g, c", "c, s").foreach { keys =>
        val plan = checkNative("select id, c, spark_partition_id() from " +
          s"(select /*+ repartition(7, $keys) */ * from many where id >= 0)")
        assert(collect(plan) { case e: NativeShuffleExchangeExec => e }.nonEmpty)
      }
    }
  }

  test("gom nhóm trả đúng chuỗi của dòng đầu nhóm") {
    withData {
      checkNative("select c, count(*), sum(id) from one group by c")
      checkNative("select c from one group by c")
      checkNative("select distinct c, g from one")
      checkNative("select upper(c), count(id) from one group by c")
      checkNative("select g, c, count(*) from one group by g, c")
      checkNative("select lower(s) collate utf8_lcase, count(*) from one group by 1")
      // Vùng đệm chuỗi không sửa tại chỗ được nên Spark dùng SortAggregate
      checkNative("select c, max(s), count(*) from one group by c")
      checkNative("select c, first(s), last(id) from one group by c")
    }
  }

  test("đếm giá trị khác nhau của chuỗi có collation") {
    withData {
      checkNative("select count(distinct c) from one")
      checkNative("select g, count(distinct c), count(*) from one group by g")
      checkNative("select c, count(distinct g), sum(id) from one group by c")
    }
  }

  test("window theo khoá collation") {
    withData {
      checkNative("select id, c, row_number() over (partition by c order by id) from many")
      checkNative("select id, c, count(*) over (partition by c) from many")
      checkNative("select id, c, rank() over (partition by g order by c), " +
        "dense_rank() over (partition by g order by c) from many")
      checkNative("select id, c, sum(id) over (partition by g order by c) from many")
      checkNative("select id, c, rank() over (order by c desc) from many")
    }
  }

  test("giới hạn số dòng mỗi nhóm của window") {
    withData {
      checkNative("select * from (select id, c, " +
        "rank() over (partition by c order by g) as r from many) where r <= 2")
      checkNative("select * from (select id, c, " +
        "row_number() over (partition by g order by c, id) as r from many) where r <= 3")
      checkNative("select * from (select id, c, " +
        "dense_rank() over (partition by g order by c) as r from many) where r <= 2")
    }
  }

  test("phần chưa chắc chắn vẫn do Spark chạy") {
    withData {
      checkPartlyNative("select c, collect_list(id) from one where id >= 0 group by c",
        FallbackReason.COLLATION)
      checkPartlyNative("select id from one where id >= 0 order by s collate unicode_ci, id",
        FallbackReason.COLLATION)
      checkPartlyNative("select id, struct(c) as k from one where id >= 0 order by k, id",
        FallbackReason.COLLATION)
    }
  }
}
