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

import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SQLConf

/** Bước trả kết quả của approx_count_distinct và collect_set chạy bằng Rust. */
class FinalCollectSuite extends NativeEngineTestBase {

  // Giữ hai bước gộp và không cho Spark chuyển sang gộp theo sắp xếp, vì thứ tự tập sẽ khác
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")
    .set("spark.sql.objectHashAggregate.sortBased.fallbackThreshold", "1000000")

  private val bypass = SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true"

  private val data =
    """select id, cast(id % 5 as int) g
      |, if(id % 7 = 0, null, cast(id % 113 as int)) i
      |, cast(id % 300 - 150 as smallint) sh
      |, cast(id % 200 - 100 as tinyint) bt
      |, if(id % 13 = 0, null, (id % 97) * 10000000019L) l
      |, if(id % 11 = 0, null, concat(repeat('é', cast(id % 4 as int)), cast(id % 59 as string))) s
      |, case when id % 10 = 0 then double('NaN') when id % 10 = 1 then -0.0D
      |    when id % 10 = 2 then 0.0D when id % 10 = 3 then null
      |    when id % 10 = 4 then double('-Infinity') else (id % 61) * 0.25D end d
      |, case when id % 10 = 0 then float('NaN') when id % 10 = 1 then float('-0.0')
      |    when id % 10 = 2 then null else cast(id % 61 as float) end f
      |, date_add(date'2020-01-01', cast(id % 71 as int)) dt
      |, timestamp_micros((id % 83) * 1000003) ts
      |, cast(timestamp_micros((id % 89) * 3600000007L) as timestamp_ntz) ntz
      |, id % 3 = 0 flag
      |, cast(id % 20 as decimal(10,2)) dec
      |, cast(cast(id % 6 as string) as binary) bin
      |from range(2000)""".stripMargin

  private val columns =
    Seq("i", "sh", "bt", "l", "s", "d", "f", "dt", "ts", "ntz", "flag")

  // Số giá trị khác nhau của từng nhóm, gồm các mốc bảng băm phải nới
  private val sizes = Seq(1, 2, 3, 11, 12, 13, 23, 24, 25, 47, 48, 95, 96, 191, 1000, 3000)

  private def prepare(): Unit = createData("fc", data)

  private def prepareSets(): Unit = {
    val parts = sizes.map { n =>
      s"select $n as n, explode(sequence(0, ${2 * n - 1})) as x"
    }.mkString(" union all ")
    createData("sets",
      s"""select n, cast((x % n) * 10007 - 500 as int) i
         |, ((x % n) - 3) * 4294967311L l
         |, concat('khoá ', cast(x % n as string)) s
         |, if(x % 5 = 0, null, cast(x % n as int)) holes
         |from ($parts)""".stripMargin)
  }

  private def grouped(aggregates: String): String = s"select g, $aggregates from fc group by g"

  test("collect_set bước cuối với các kiểu được hỗ trợ") {
    prepare()
    columns.foreach { column =>
      checkNative(grouped(s"collect_set($column)"))
      checkNative(grouped(s"collect_set($column) respect nulls"))
      checkNative(s"select collect_set($column) from fc")
    }
  }

  test("collect_set với tập từ một tới vài nghìn phần tử") {
    prepareSets()
    Seq("i", "l", "s", "holes").foreach { column =>
      checkNative(s"select n, collect_set($column) from sets group by n")
      checkNative(s"select n, collect_set($column) respect nulls from sets group by n")
      checkNative(s"select collect_set($column) from sets")
    }
  }

  test("collect_set khi Spark gộp cả tập một lần") {
    // Mỗi partition có tập riêng và nhỏ, nên bảng của Spark đông hơn bình thường
    createData("ranges", "select id, id % 2 as g, id * 7 as v, cast(id as string) s from range(90)",
      partitions = 9)
    Seq("v", "s").foreach { column =>
      checkNative(s"select collect_set($column) from ranges")
      Seq("0", "1000000000").foreach { threshold =>
        checkNative(s"select g, collect_set($column) from ranges group by g",
          SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> threshold)
      }
    }
  }

  test("collect_set nhiều nhóm và nhiều partition") {
    prepare()
    checkNative("select id % 500 as k, collect_set(i), collect_set(s) from fc group by id % 500")
    checkNative("select i, collect_set(sh), count(*) from fc group by i")
  }

  test("collect_set với giá trị trùng mã băm") {
    // 0 và 4294967297 cùng mã băm, null cũng có mã băm 0
    createData("same",
      """select id % 2 as g, case id % 5 when 0 then 0L when 1 then 4294967297L
        |  when 2 then null when 3 then 8589934594L else -1L end as v
        |from range(100)""".stripMargin)
    checkNative("select g, collect_set(v) from same group by g")
    checkNative("select g, collect_set(v) respect nulls from same group by g")
    checkNative("select collect_set(v) respect nulls from same")
  }

  test("collect_set một bước") {
    prepare()
    Seq("i", "s", "d", "l").foreach { column =>
      checkNative(grouped(s"collect_set($column)"), bypass)
    }
  }

  test("collect_set kiểu chưa hỗ trợ ở lại Spark ở bước cuối") {
    prepare()
    Seq("dec", "bin", "struct(i, s)", "array(i)").foreach { column =>
      checkPartlyNative(grouped(s"collect_set($column)"), FallbackReason.EXPRESSION)
    }
  }

  test("approx_count_distinct với nhiều kiểu và độ chính xác") {
    prepare()
    columns.foreach { column =>
      checkNative(grouped(s"approx_count_distinct($column)"))
      checkNative(s"select approx_count_distinct($column) from fc")
    }
    Seq("0.39", "0.1", "0.02", "0.01").foreach { sd =>
      checkNative(grouped(s"approx_count_distinct(l, $sd), approx_count_distinct(s, $sd)"))
      checkNative(s"select approx_count_distinct(id, $sd) from fc")
    }
    checkNative(grouped("approx_count_distinct(i), approx_count_distinct(s)"), bypass)
  }

  test("approx_count_distinct qua các vùng ước lượng") {
    // Số giá trị khác nhau đi qua đếm tuyến tính, hiệu chỉnh độ lệch và ước lượng thô
    val parts = Seq(1, 10, 100, 300, 400, 500, 1000, 2000, 2600, 5000, 40000).map { n =>
      s"select $n as n, id from range($n)"
    }.mkString(" union all ")
    createData("cards", parts)
    Seq("0.39", "0.05", "0.01").foreach { sd =>
      checkNative(s"select n, approx_count_distinct(id, $sd) from cards group by n")
    }
  }

  test("không có dòng nào") {
    prepare()
    checkNative("select approx_count_distinct(i), collect_set(s) from fc where id < 0")
    checkNative(
      "select g, approx_count_distinct(i), collect_set(s) from fc where id < 0 group by g",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
  }

  test("hai hàm đi cùng các hàm gộp khác") {
    prepare()
    checkNative(grouped(
      "collect_set(i), approx_count_distinct(s), count(*), sum(id), collect_list(dt)"))
  }
}
