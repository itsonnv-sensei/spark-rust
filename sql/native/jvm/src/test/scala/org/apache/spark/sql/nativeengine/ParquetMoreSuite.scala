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

/** Phần bổ sung khi đọc Parquet: cột INTERVAL ANSI. */
class ParquetMoreSuite extends NativeEngineTestBase {

  test("đọc cột INTERVAL ANSI từ bảng Parquet") {
    withTable("khoang") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        sql(
          """CREATE TABLE khoang USING parquet AS
            |SELECT /*+ COALESCE(1) */ id,
            |  IF(id % 7 = 0, NULL, make_ym_interval(0, CAST(id - 50 AS INT))) AS ym,
            |  IF(id % 5 = 0, NULL, make_dt_interval(CAST(id - 50 AS INT), 1, 2, 3.000004)) AS dt,
            |  CAST(CAST(id AS INT) AS INTERVAL YEAR) AS y,
            |  CAST(CAST(id AS INT) AS INTERVAL DAY) AS d
            |FROM range(100)""".stripMargin)
      }
      checkNative("SELECT id, ym, dt, y, d FROM khoang WHERE id >= 0")
      checkNative("SELECT dt, ym FROM khoang WHERE ym IS NOT NULL AND dt IS NOT NULL")
    }
  }
}
