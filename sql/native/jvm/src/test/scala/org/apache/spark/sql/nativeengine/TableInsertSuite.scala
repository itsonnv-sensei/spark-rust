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

/** INSERT vào bảng có cột CHAR, VARCHAR và cột số hẹp hơn dữ liệu nguồn. */
class TableInsertSuite extends NativeEngineTestBase {

  // Spark tự ghi dòng này khi task ghi file bị lỗi
  override protected def expectedErrors: Set[String] = Set("Aborting task")

  private val columns = "(i tinyint, c char(5), v varchar(5)) using parquet"

  /** Ghi vào bảng mới rồi đọc lại bằng Spark, hoặc trả lỗi của lần ghi. */
  private def insert(query: String, engine: Boolean): Outcome = {
    var outcome: Outcome = null
    withTable("dich") {
      sql(s"create table dich $columns")
      outcome = outcomeOf {
        withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
          sql(s"insert into dich $query").collect()
        }
        withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
          sql("select * from dich").collect().toSeq.map(_.toString).sorted
        }
      }
    }
    outcome
  }

  private def withSource(f: => Unit): Unit = withTempView("nguon") {
    createData("nguon",
      """select cast(id as int) i,
        |  case when id % 3 = 0 then 'é ' when id % 3 = 1 then 'abcde    ' end s,
        |  id from range(100)""".stripMargin)
    f
  }

  test("đệm CHAR và cắt dấu cách thừa như Spark") {
    withSource {
      val query = "select i, s, s from nguon"
      assert(insert(query, engine = true) == insert(query, engine = false))
    }
  }

  test("chuỗi quá dài và số tràn báo đúng lỗi Spark") {
    withSource {
      Seq(
        "select i, 'abcdefg', s from nguon where id = 5",
        "select i, s, concat('abcdef', s) from nguon where id = 4",
        "select i * 1000, s, s from nguon where id = 7",
        // Lỗi ở phép nhân bên trong, và lỗi ở biểu thức dùng cho hai cột
        "select i * 2147483647, s, s from nguon where id = 7",
        "select 1 div (i - 7), s, s from nguon where id = 7").foreach { query =>
        val expected = insert(query, engine = false)
        assert(expected.isInstanceOf[Failure])
        assert(insert(query, engine = true) == expected, query)
      }
    }
  }

  test("đọc cột CHAR được đệm bằng Rust") {
    withTable("t") {
      sql("create table t (c char(5)) using parquet")
      sql("insert into t values ('a'), ('abcde'), (null)")
      checkNative("select c, length(c) from t")
    }
  }
}
