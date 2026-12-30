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

package org.apache.spark.sql.nativeengine.serde

import scala.util.Try

import org.apache.spark.sql.catalyst.util.DateTimeUtils

/** Tuỳ chọn ngày giờ khi đọc JSON và CSV, khoá đã hạ về chữ thường. */
private[serde] object ReadFormats {

  val Keys: Set[String] = Set("dateformat", "timestampformat", "timestampntzformat")

  /** Engine hiểu mọi mẫu đã đặt và múi giờ, nếu có, là hợp lệ. */
  def supported(options: Map[String, String]): Boolean = {
    val date = options.get("dateformat").forall(p => isPattern(p) && !hasTimeField(p))
    val timestamps = Seq("timestampformat", "timestampntzformat")
      .flatMap(options.get)
      .forall(isPattern)
    val zone = options.get("timezone")
      .forall(id => id != null && Try(DateTimeUtils.getZoneId(id)).isSuccess)
    date && timestamps && zone
  }

  private def isPattern(pattern: String): Boolean =
    pattern != null && TimeFormatSerde.isInputPattern(pattern)

  // Chữ trong dấu nháy không phải trường
  private def hasTimeField(pattern: String): Boolean =
    pattern.replaceAll("'[^']*'", "").exists(c => "HkhKmsSaXZ".indexOf(c.toInt) >= 0)
}
