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

/** Đọc file Parquet ghi theo schema cũ bằng schema mới. */
class ParquetEvolutionSuite extends NativeEngineTestBase {

  /** Ghi `query` thành nhiều row group rồi đọc lại bằng `schema` dưới tên `t`. */
  private def withOldFile(query: String, schema: String)(body: => Unit): Unit = {
    withTempPath { path =>
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql(query).coalesce(1).write
          .option("parquet.block.size", "1024")
          .option("parquet.page.row.count.limit", "50")
          .parquet(path.getCanonicalPath)
      }
      spark.read.schema(schema).parquet(path.getCanonicalPath).createOrReplaceTempView("t")
      withTempView("t")(body)
    }
  }

  /** Như checkNative, thêm điều kiện mọi file đều do engine tự đọc. */
  private def checkRead(query: String): Unit = {
    val plan = checkNative(query)
    def total(name: String): Long = collect(plan) { case native: NativeExec =>
      native.metrics.get(name).fold(0L)(_.value)
    }.sum
    val (read, rest) = (total("nativeFiles"), total("sparkFiles"))
    assert(read > 0 && rest == 0, s"$query: engine đọc $read file, Spark đọc $rest file")
  }

  test("cột thêm sau nhận giá trị mặc định, kể cả khi lọc theo cột đó") {
    withTable("t") {
      spark.sql("create table t (a int) using parquet")
      spark.sql("insert into t select /*+ coalesce(1) */ cast(id as int) from range(500)")
      spark.sql("alter table t add column b int default 5")
      spark.sql("alter table t add column c string default 'moi'")
      spark.sql("alter table t add column d decimal(30, 4) default 12.5")
      spark.sql("alter table t add column e double default double('NaN')")
      spark.sql("insert into t values (1000, 7, null, null, -0.0)")
      checkRead("select a, b, c, d, e from t where a >= 0")
      checkRead("select a, b from t where b = 5 and a < 10")
      checkRead("select a, b from t where b > 5")
      checkRead("select a, c from t where c is not null and a > 490")
      checkRead("select a from t where b is null")
    }
  }

  test("struct thiếu trường con nhận null") {
    val query = "select id, if(id % 3 = 0, null, named_struct('a', id)) s, " +
      "array(named_struct('a', id), null) l, map(id, named_struct('a', id)) m from range(300)"
    val struct = "struct<a: bigint, b: string, c: array<int>>"
    withOldFile(query, s"id bigint, s $struct, l array<$struct>, m map<bigint, $struct>") {
      checkRead("select id, s, l, m from t where id >= 0")
      checkRead("select id, s.b, s.a from t where s is not null")
      checkRead("select id from t where s is null")
    }
  }

  test("struct thiếu mọi trường cần đọc do Spark đọc") {
    val query = "select id, named_struct('a', id) s from range(100)"
    withOldFile(query, "id bigint, s struct<b: int>") {
      compare("select id, s from t where id >= 0", Nil)
    }
  }

  test("nới kiểu khi đọc bằng bộ đọc vector") {
    val query = "select cast(id - 150 as int) i, cast(id / 7 as float) f, " +
      "cast(id - 150 as decimal(7, 2)) d, cast(id - 150 as bigint) l, " +
      "date_add(date'2020-01-01', cast(id as int)) day, cast(id - 150 as int) j from range(300)"
    val schema = "i bigint, f double, d decimal(20, 6), l decimal(25, 3), " +
      "day timestamp_ntz, j double"
    withOldFile(query, schema) {
      checkRead("select * from t where i >= -1000")
      checkRead("select i, d from t where i > 100")
      checkRead("select i, day from t where i = 3")
    }
    withOldFile("select cast(id - 5 as int) i from range(10)", "i decimal(12, 2)") {
      checkRead("select i from t where i is not null")
    }
  }

  test("cặp kiểu Spark không đọc được vẫn báo đúng lỗi") {
    withOldFile("select id from range(1)", "id int") {
      checkNativeFails("select id from t where id > 0", "FAILED_READ_FILE",
        "spark.sql.adaptive.enabled" -> "false")
    }
  }

  test("số thứ tự dòng tính cả row group bị bỏ qua") {
    // View tạm không có cột _metadata nên phải dùng bảng
    withTable("numbers") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.range(2000).coalesce(1).write
          .option("parquet.block.size", "1024")
          .option("parquet.page.row.count.limit", "50")
          .format("parquet").saveAsTable("numbers")
      }
      checkRead("select _metadata.row_index, id from numbers where id >= 0")
      checkRead("select _metadata.row_index, id from numbers where id > 1500")
      checkRead("select _metadata.row_index from numbers where id = 1234")
    }
  }

  test("TIME đọc theo độ chính xác của schema mới") {
    val query = "select id, make_time(cast(id % 24 as int), 5, id % 60 + 0.123456) v " +
      "from range(200)"
    withOldFile(query, "id bigint, v time(3)") {
      checkRead("select id, v from t where id >= 0")
    }
    withOldFile("select id from range(10)", "id time(6)") {
      compare("select id from t", Seq("spark.sql.adaptive.enabled" -> "false"))
    }
  }
}
