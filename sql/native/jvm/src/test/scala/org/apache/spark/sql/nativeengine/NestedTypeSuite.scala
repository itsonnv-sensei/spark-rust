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

import java.io.File

import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Cột ARRAY, MAP, STRUCT đi qua các toán tử của engine mà không đổi giá trị. */
class NestedTypeSuite extends NativeEngineTestBase {

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"
  private val variants = Seq(Nil, Seq(smallBatch), Seq(noAqe, noCodegen))

  private var base: File = _

  // id là khoá, mỗi cột có dòng null, giá trị rỗng, phần tử null và giá trị lồng hai tầng
  private val source =
    """select id, cast(id % 7 as int) as g
      |, if(id % 5 = 0, null, transform(sequence(0, cast(id % 4 as int)),
      |    i -> if((i + id) % 3 = 0, null, cast(i * id as int)))) as ai
      |, if(id % 11 = 0, array(), array(concat('é', cast(id as string)), null, '')) as as_
      |, if(id % 6 = 0, null, named_struct('x', id * 2, 'y', if(id % 4 = 0, null,
      |    concat('y', cast(id as string))), 'x', cast(id as decimal(38, 10)))) as st
      |, if(id % 9 = 0, null, map('a', id, 'b', if(id % 2 = 0, null, id + 1))) as m
      |, array(named_struct('p', array(id, null), 'q', map(id, array(cast(id as double)))),
      |    if(id % 3 = 0, null, named_struct('p', null, 'q', map()))) as deep
      |, array(cast('NaN' as double), -0.0d, cast(id as double), null) as ad
      |, array(id % 2 = 0, null, id % 3 = 0) as ab
      |, struct(date_add(date'1960-01-01', cast(id * 31 as int)) as d,
      |    timestamp_micros(id * 123456789012L) as t, cast(null as tinyint) as n) as dt
      |from range(0, 300, 1, 3)""".stripMargin

  private val nested = "ai, as_, st, m, deep, ad, ab, dt"

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()
    createData("t", source)
    createData("small", "select id, cast(id % 7 as int) as g, array(id, id + 1) as a, " +
      "struct(id as z) as s from range(50)", partitions = 2)
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val path = new File(base, "t").getCanonicalPath
      // STRUCT có tên trường trùng không ghi được ra Parquet nên thay cột đó
      spark.sql(source).withColumn("st", expr("struct(id as x, g as y)")).write.parquet(path)
      spark.read.parquet(path).createOrReplaceTempView("p")
    }
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  Seq("t", "p").foreach { from =>
    test(s"Project và Filter giữ nguyên cột lồng nhau, bảng $from") {
      variants.foreach { confs =>
        checkNative(s"select id + 1, $nested from $from", confs: _*)
        checkNative(s"select $nested from $from where id % 3 = 1 and g > 2", confs: _*)
      }
    }

    test(s"IS NULL, COALESCE, IF, CASE trên kiểu lồng nhau, bảng $from") {
      checkNative(s"select id, ai is null, m is not null, st is null from $from " +
        "where st is not null or id % 5 = 1")
      checkNative("select coalesce(ai, array(1, null)), if(g > 3, as_, null), " +
        s"case when g = 1 then st when g = 2 then null else st end, coalesce(m, map('z', 0L)) " +
        s"from $from", smallBatch)
    }

    test(s"shuffle, sắp xếp, giới hạn mang theo cột lồng nhau, bảng $from") {
      variants.foreach { confs =>
        checkNative(s"select /*+ repartition(4, g) */ id, $nested from $from", confs: _*)
        checkNative(s"select id, $nested from $from order by g desc, id", confs: _*)
        checkNative(s"select id, $nested from $from sort by g, id", confs: _*)
        compare(s"select id, $nested from $from order by id limit 11", confs)
      }
    }

    test(s"nối và cửa sổ mang theo cột lồng nhau, bảng $from") {
      variants.foreach { confs =>
        Seq("broadcast(r)", "merge(r)", "shuffle_hash(r)").foreach { hint =>
          Seq("join", "left join").foreach { join =>
            checkNative(s"select /*+ $hint */ l.id, l.ai, l.st, l.m, r.a, r.s from $from l " +
              s"$join small r on l.id = r.id", confs: _*)
          }
        }
        checkNative("select id, ai, st, m, deep, " +
          s"row_number() over (partition by g order by id) from $from", confs: _*)
      }
    }

    test(s"UNION ALL, GROUP BY ROLLUP và đếm cột lồng nhau, bảng $from") {
      checkNative(s"select id, ai, m from $from union all select id, a, null from " +
        s"(select id + 1000 as id, array(g, null) as a from small) where id > 1010")
      checkNative(s"select g, count(ai), count(st), count(m), count(*) from $from group by g")
    }
  }

  test("băm kiểu lồng nhau giống Spark") {
    checkNative("select hash(ai), hash(as_), hash(st), hash(ad), hash(dt), hash(ab) from t")
    checkNative("select xxhash64(ai, st, as_), xxhash64(ad, dt, g), xxhash64(ab) from t",
      smallBatch)
  }

  test("hằng lồng nhau") {
    checkNative("select id + 1, array(1, 2, null), map('a', 1, 'b', null), named_struct('a', 1, " +
      "'b', array('x', '')), cast(array() as array<int>), array(array(1.5d), null) " +
      "from range(20)", smallBatch)
  }

  test("nhóm theo, xếp theo và so sánh kiểu lồng nhau vẫn đúng") {
    compare("select st, count(*) from p group by st", Nil)
    compare("select ai, count(*) from t group by ai", Nil)
    compare("select id, ai from t order by ai, id", Nil)
    compare("select id from t where ai = array(0, 1)", Nil)
    compare("select l.id, r.id from t l join t r on l.ai = r.ai where l.id < 20", Nil)
    compare("select id, max(ai) over (partition by g) from t", Nil)
  }

  test("dòng trước dòng lỗi được trả ra cùng cột lồng nhau") {
    compare("select ai, st, 100 div (id - 150) from t", Seq(ansi))
  }

  test("mảng dài hơn một batch và chuỗi lớn bên trong") {
    checkNative("select id, a from (select id, sequence(0, 20000 + id) as a from range(5)) " +
      "where id <> 2")
    checkNative("select id, array(repeat('ab', 100000), cast(id as string)) from range(20)",
      smallBatch)
  }
}
