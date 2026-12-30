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
import org.apache.spark.sql.execution.aggregate.ObjectHashAggregateExec
import org.apache.spark.sql.internal.SQLConf

/** Các hàm gộp gom danh sách, percentile và mode chạy bằng Rust. */
class CollectSuite extends NativeEngineTestBase {

  // Giữ hai bước Partial và Final để vùng đệm đi qua shuffle
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")

  private val data =
    """select id, cast(id % 5 as int) g
      |, if(id % 7 = 0, null, cast(id % 13 as int)) i
      |, if(id % 11 = 0, null, concat('s', cast(id % 9 as string))) s
      |, cast(concat('b', cast(id % 6 as string)) as binary) bin
      |, case when id % 10 = 0 then double('NaN') when id % 10 = 1 then -0.0D
      |    when id % 10 = 2 then 0.0D when id % 10 = 3 then null
      |    else (id % 8) * 0.25D end d
      |, cast((id % 20 - 10) * 1.25 as decimal(10,2)) dec
      |, cast(concat(cast(id % 9 as string), '123456789012345678901234567.5')
      |    as decimal(38,4)) big
      |, date_add(date'2020-01-01', cast(id % 17 as int)) dt
      |, timestamp_micros(id * 1000003) ts
      |, id % 2 = 0 flag
      |from range(500)""".stripMargin

  private def prepare(): Unit = createData("cd", data)

  private def grouped(columns: String): String = s"select g, $columns from cd group by g"

  // Cột không dùng có thể sinh Project chạy bằng Rust nên chỉ kiểm tra lý do
  private def checkLeftToSpark(query: String, reason: FallbackReason.Value): Unit = {
    val (_, plan) = compare(query, Nil)
    assert(fallbacks(plan).exists(_.reason == reason),
      s"Không thấy lý do $reason, chỉ có ${fallbacks(plan)}.\nKế hoạch:\n$plan")
  }

  // Kiểu chưa tính lại được mã băm thì bước cuối do Spark chạy, các bước trước chạy bằng Rust
  private def checkSet(query: String): Unit = {
    val plan = checkPartlyNative(query, FallbackReason.EXPRESSION)
    val partial = nativePlans(plan).collect { case native: NativeExec => native.operators }
    assert(partial.flatten.exists(_.isInstanceOf[ObjectHashAggregateExec]), plan)
  }

  test("collect_list giữ thứ tự dòng với các kiểu phẳng") {
    prepare()
    Seq("id", "i", "s", "bin", "d", "dec", "big", "dt", "ts", "flag").foreach { column =>
      checkNative(grouped(s"collect_list($column)"))
    }
    checkNative("select collect_list(i), collect_list(s) from cd")
    checkNative(grouped("collect_list(i), count(*), sum(id), max(s)"))
  }

  test("collect_list với phần tử STRUCT và ARRAY") {
    prepare()
    checkNative(grouped("collect_list(struct(id, i, s, d, dec, big, dt, ts, flag))"))
    checkNative(grouped("collect_list(named_struct('a', s, 'b', struct(bin, big)))"))
    checkNative(grouped("collect_list(array(i, cast(id as int)))"))
    checkNative(grouped("collect_list(array(struct(s, dec)))"))
  }

  test("collect_list và collect_set giữ null khi RESPECT NULLS") {
    prepare()
    checkNative(grouped("collect_list(i) respect nulls, collect_list(s) respect nulls"))
    checkNative(grouped("collect_set(i) respect nulls"))
  }

  test("collect_list sắp theo chính giá trị") {
    prepare()
    Seq("i", "s", "d", "big").foreach { column =>
      checkNative(grouped(s"collect_list($column) within group (order by $column)"))
      checkNative(grouped(s"collect_list($column) within group (order by $column desc)"))
    }
  }

  test("collect_set bỏ trùng như Spark") {
    prepare()
    Seq("i", "s", "d", "cast(d as float)", "dt", "ts", "flag").foreach { c =>
      checkNative(grouped(s"collect_set($c)"))
    }
    Seq("bin", "dec", "big", "struct(i, d)").foreach { c =>
      checkSet(grouped(s"collect_set($c)"))
    }
    checkNative("select collect_set(d), collect_set(s), count(*) from cd")
  }

  test("không có dòng nào") {
    prepare()
    checkNative(
      """select collect_list(i), listagg(s), percentile(i, 0.5), median(dec)
        |, mode(i, true) from cd where id > 100000""".stripMargin)
    checkNative("select collect_set(s) from cd where id > 100000")
  }

  test("listagg với dấu ngăn và thứ tự") {
    prepare()
    checkNative(grouped("listagg(s), listagg(s, ', '), string_agg(s, '|')"))
    checkNative(grouped("listagg(bin, X'00')"))
    checkNative(grouped("listagg(s, ',') within group (order by s)"))
    checkNative(grouped("listagg(s, ',') within group (order by s desc)"))
    checkNative("select listagg(s, null) from cd")
  }

  test("percentile, median, percentile_cont và percentile_disc") {
    prepare()
    Seq("i", "id", "dec", "big", "if(d = 0, 1.0D, d)").foreach { c =>
      checkNative(grouped(s"percentile($c, 0.3), median($c)"))
      checkNative(grouped(s"percentile($c, array(0.0, 0.25, 0.7, 1.0))"))
      checkNative(grouped(
        s"""percentile_cont(0.33) within group (order by $c)
           |, percentile_cont(0.33) within group (order by $c desc)
           |, percentile_disc(0.33) within group (order by $c)
           |, percentile_disc(0.33) within group (order by $c desc)""".stripMargin))
    }
    checkNative("select percentile(id, 0.999), median(i) from cd")
  }

  test("percentile_disc theo cách tính cũ") {
    prepare()
    checkNative(grouped("percentile_disc(0.4) within group (order by i)"),
      "spark.sql.legacy.percentileDiscCalculation" -> "true")
  }

  test("mode tất định") {
    prepare()
    Seq("i", "s", "bin", "d", "dec", "big", "dt", "flag").foreach { column =>
      checkNative(grouped(s"mode($column, true)"))
      checkNative(grouped(s"mode() within group (order by $column)"))
      checkNative(grouped(s"mode() within group (order by $column desc)"))
    }
  }

  test("đối số lỗi báo cùng lỗi với Spark") {
    prepare()
    checkNativeFails("select collect_list(cast(s as int)) from cd where s = 's1'",
      "CAST_INVALID_INPUT",
      SQLConf.ANSI_ENABLED.key -> "true")
  }

  test("trường hợp để Spark chạy") {
    prepare()
    checkLeftToSpark(grouped("mode(id)"), FallbackReason.EXPRESSION)
    checkLeftToSpark(grouped("percentile(i, 0.5, id)"), FallbackReason.EXPRESSION)
    checkLeftToSpark(grouped("collect_list(map(i, s)) filter (where i is not null)"),
      FallbackReason.DATA_TYPE)
  }
}
