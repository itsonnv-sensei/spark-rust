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
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.internal.SQLConf

/** count_min_sketch, schema_of_variant_agg, option của to_json và normalize. */
class MissingFunctionSuite extends NativeEngineTestBase {

  // Gộp Partial với Final thành Complete thì không còn bước Partial để thử
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")

  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    registerSparkOnly()
    createData("sketches",
      """select id, cast(id % 4 as int) as g
        |  , if(id % 11 = 0, null, cast(id % 37 - 18 as tinyint)) as i8
        |  , if(id % 13 = 0, null, cast(id % 1000 - 500 as smallint)) as i16
        |  , if(id % 7 = 0, null, cast(id % 101 as int)) as i32
        |  , if(id % 9 = 0, null, (id % 53 - 26) * 100000000000) as i64
        |  , case when id % 8 = 0 then null when id % 19 = 0 then ''
        |      when id % 23 = 0 then cast(X'ff00c3' as string)
        |      else concat('khoá ', cast(id % 29 as string)) end as s
        |  , if(id % 10 = 0, null, cast(concat('b', cast(id % 21 as string)) as binary)) as bin
        |from range(900)""".stripMargin)
    createData("clock",
      """select id, cast(concat(cast(id % 24 as string), ':', cast(id % 60 as string)
        |  , ':00.000001') as time) as t
        |from range(100)""".stripMargin)
    createData("variants",
      """select id, cast(id % 5 as int) as g, parse_json(
        |    case id % 8
        |      when 0 then null
        |      when 1 then 'null'
        |      when 2 then concat('{"a":', id, ',"b":true}')
        |      when 3 then concat('{"a":', id, '.25,"c":"x","Ả":1}')
        |      when 4 then concat('[', id, ', 1.5, null]')
        |      when 5 then '"s"'
        |      when 6 then concat('{"a":', id, '.5e0,"d":{"e":[', id, ']},"B":[]}')
        |      else '{"a":123456789012345678901234567890.5,"b":null}'
        |    end) as v
        |from range(240)""".stripMargin)
    createData("typed_variants",
      """select id, cast(id % 4 as int) as g
        |  , case id % 4
        |      when 0 then to_variant_object(named_struct('k'
        |        , date_add(date'2020-01-01', cast(id as int))))
        |      when 1 then to_variant_object(named_struct('k', timestamp_seconds(id)))
        |      when 2 then to_variant_object(named_struct(
        |          'k', timestamp_ntz'2020-01-01 00:00:00'
        |        , 'f', cast(id as float), 'd', cast(id as double)))
        |      else to_variant_object(named_struct(
        |          'b', cast('x' as binary), 'm', map('z', id)
        |        , 'dec', cast(id as decimal(38, 18))))
        |    end as v
        |from range(80)""".stripMargin)
    createData("documents",
      """select id
        |  , named_struct('b', id, 'a', cast(id % 3 as int), 'é', 'x', 'Z', cast(null as string)
        |      , 'n', named_struct('y', 1, 'x', array(named_struct('d', 2, 'c', 3)))) as s
        |  , map('z', id, 'a', null, 'Ω', 1L, concat('k', cast(id % 4 as string)), 2L) as m
        |  , map(2, 'two', 10, 'ten', cast(id % 5 + 100 as int), null) as mi
        |  , case id % 6
        |      when 0 then null
        |      when 1 then 'Tiếng Việt 中文'
        |      when 2 then concat('😀', cast(id as string))
        |      when 3 then cast(X'417FC280' as string)
        |      when 4 then cast(X'ff0A22' as string)
        |      else 'plain "quoted" \\ text'
        |    end as t
        |from range(60)""".stripMargin)
    createData("forms",
      """select id
        |  , case id % 6
        |      when 0 then null
        |      when 1 then concat('Tiếng Việt ', cast(id as string))
        |      when 2 then cast(X'546965CC82CC816E67' as string)
        |      when 3 then cast(X'EFAC81C2B2E291A0E38DBFEFBDB1E284ABE284A6' as string)
        |      when 4 then '한글 かな 漢字 ｶﾞ'
        |      else cast(X'61CC81CCA3' as string)
        |    end as s
        |  , case id % 4 when 0 then 'nfc' when 1 then 'NFD' when 2 then 'nfkc' else 'NFKD' end as f
        |from range(120)""".stripMargin)
  }

  // Bước cuối có hàm chỉ Spark tính được, còn bước Partial vẫn chạy bằng Rust
  private def checkSparkFinal(query: String): Unit = {
    val plan = checkPartlyNative(query, FallbackReason.EXPRESSION)
    val partials = collectWithSubqueries(plan) {
      case a: BaseAggregateExec if a.aggregateExpressions.exists(_.mode == Partial) => a
    }
    assert(partials.isEmpty, s"Bước Partial không chạy bằng Rust:\n$plan")
  }

  private def sketchColumns: String = Seq("i8", "i16", "i32", "i64", "s", "bin")
    .map(c => s"count_min_sketch($c, 0.1d, 0.9d, 42) as $c")
    .mkString(", ")

  test("count_min_sketch khớp từng byte trên mọi kiểu nhận") {
    checkNative(s"select $sketchColumns from sketches")
    checkNative(s"select g, $sketchColumns from sketches group by g")
    checkNative(
      """select count_min_sketch(i32, 0.001d, 0.999d, -7)
        |  , count_min_sketch(s, 0.5d, 0.01d, 2147483647)
        |from sketches""".stripMargin)
  }

  test("count_min_sketch trên tập rỗng và với FILTER") {
    checkNative(s"select $sketchColumns from sketches where id < 0")
    checkNative(
      """select g, count_min_sketch(i32, 0.1d, 0.9d, 1) filter (where id % 2 = 0)
        |  , count_min_sketch(s, 0.1d, 0.9d, 1) filter (where id < 0)
        |from sketches
        |group by g""".stripMargin)
  }

  test("count_min_sketch trên TIME") {
    checkNative("select count_min_sketch(t, 0.1d, 0.9d, 3) from clock")
  }

  test("count_min_sketch: Rust gộp một phần, Spark gộp cuối") {
    checkSparkFinal(
      "select spark_only(hex(count_min_sketch(i64, 0.1d, 0.9d, 42))) from sketches")
    checkSparkFinal(
      """select g, spark_only(hex(count_min_sketch(s, 0.01d, 0.95d, 7)))
        |from sketches
        |group by g""".stripMargin)
  }

  test("schema_of_variant_agg gộp đúng lược đồ") {
    checkNative("select schema_of_variant_agg(v) from variants")
    checkNative("select g, schema_of_variant_agg(v) from variants group by g")
    checkNative("select id % 8 as k, schema_of_variant_agg(v) from variants group by id % 8")
    checkNative("select schema_of_variant_agg(v) from variants where id < 0")
    checkNative("select schema_of_variant_agg(v) filter (where id > 100) from variants")
    checkNative("select schema_of_variant_agg(v) from typed_variants")
    checkNative(
      "select g, schema_of_variant_agg(v), count(*) from typed_variants group by g")
  }

  test("schema_of_variant_agg: Rust gộp một phần, Spark gộp cuối") {
    checkSparkFinal("select spark_only(schema_of_variant_agg(v)) from variants")
    checkSparkFinal(
      "select g, spark_only(schema_of_variant_agg(v)) from typed_variants group by g")
  }

  test("to_json với sortKeys") {
    val sorted = "map('sortKeys', 'true')"
    checkNative(
      s"select to_json(s, $sorted), to_json(m, $sorted), to_json(mi, $sorted) from documents")
    checkNative(
      """select to_json(named_struct('z', m, 'a', array(s))
        |  , map('sortKeys', 'TRUE', 'ignoreNullFields', 'false'))
        |from documents""".stripMargin)
  }

  test("to_json viết ký tự ngoài ASCII thành mã") {
    checkNative(
      """select to_json(named_struct('t', t, 'é', id)
        |  , map('writeNonAsciiCharacterAsCodePoint', 'true'))
        |from documents""".stripMargin)
    checkNative(
      """select to_json(map(concat('b', t), 1, concat('a', t), 2)
        |  , map('writeNonAsciiCharacterAsCodePoint', 'true', 'sortKeys', 'true'))
        |from documents
        |where t is not null""".stripMargin)
  }

  test("to_json nhận lineSep không dùng tới") {
    checkNative("select to_json(s, map('lineSep', '|')) from documents")
  }

  test("normalize đủ bốn dạng") {
    checkNative(
      """select id, normalize(s), normalize(s, 'NFD'), normalize(s, 'nfkc'), normalize(s, 'Nfkd')
        |  , normalize(s, f)
        |from forms""".stripMargin)
  }

  test("normalize nhờ JVM khi có byte hỏng hay ký tự ngoài bảng") {
    checkNative("select id, normalize(concat(s, '🤀'), f) from forms")
    checkNative("select id, normalize(concat(s, cast(X'FF' as string)), f) from forms")
  }

  test("normalize báo lỗi khi tên dạng sai") {
    checkNativeFails(
      "select normalize(s, concat('x', f)) from forms where id = 1", "INVALID", noAqe)
  }
}
