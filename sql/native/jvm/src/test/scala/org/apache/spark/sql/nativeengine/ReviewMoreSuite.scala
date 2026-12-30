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

import org.apache.spark.sql.internal.SQLConf

/** Các ca tìm được khi rà lại phần Expand, ghi Avro và định dạng thời gian. */
class ReviewMoreSuite extends NativeEngineTestBase {

  override protected def expectedErrors: Set[String] = Set("Aborting task")

  test("UNPIVOT rồi cộng số thực giữ đúng thứ tự dòng của Spark") {
    // Cột tên k là hằng riêng của từng danh sách nhưng không phải khoá gom
    checkNative(
      """select sum(v) as tong, max(length(k)) as dai
        |from (select cast(if(id = 0, 1e16, -1e16) as double) as a, 1.0D as b
        |  from range(0, 2, 1, 1))
        |unpivot (v for k in (a, b))""".stripMargin)
  }

  test("trường STRUCT chỉ khác chữ hoa thường thì ghi Avro báo lỗi như Spark") {
    val query = "select named_struct('a', id, 'A', id) as s from range(0, 1, 1, 1)"
    withTempDir { root =>
      val conditions = Seq(false, true).map { engine =>
        val dir = new File(root, engine.toString).getCanonicalPath
        withSQLConf(
          NativeEngineConf.ENABLED.key -> engine.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val outcome = outcomeOf {
            spark.sql(query).write.format("org.apache.spark.sql.avro.AvroFileFormat").save(dir)
            Nil
          }
          // Tham số của lỗi chứa đường dẫn nên chỉ so tên lỗi
          outcome match {
            case failure: Failure => failure.condition
            case _ => "ghi được"
          }
        }
      }
      assert(conditions.head != "ghi được" && conditions.distinct.size == 1, conditions)
    }
  }

  test("from_unixtime giữ phần lẻ giây sinh ra khi phép nhân micro giây bị tràn") {
    checkNative(
      "select from_unixtime(id, 'yyyy-MM-dd HH:mm:ss.SSSSSS') as s " +
        "from range(10000000000000, 10000000000003, 1, 1)",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC")
  }
}
