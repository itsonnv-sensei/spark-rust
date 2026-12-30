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

package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow

/** Cho engine Rust đọc các dòng bên broadcast, gồm cả lớp mà package khác không thấy được. */
private[sql] object NativeBuildRows {

  /** Đối tượng có thể sống suốt đời JVM, không được dùng làm khoá lưu bảng. */
  def isShared(relation: AnyRef): Boolean = relation match {
    case rows: Array[InternalRow] => rows.isEmpty
    case _ => (relation eq EmptyHashedRelation) || hasNullKey(relation)
  }

  /** Bên dựng của NOT IN có khoá null, Spark không giữ dòng nào. */
  def hasNullKey(relation: AnyRef): Boolean = relation eq HashedRelationWithAllNullKeys

  /** Mỗi dòng một lần, cùng khoá theo thứ tự `get(key)`. Đối tượng dòng được dùng lại. */
  def apply(relation: AnyRef): Iterator[InternalRow] = relation match {
    case EmptyHashedRelation | HashedRelationWithAllNullKeys => Iterator.empty
    case rows: Array[InternalRow] => rows.iterator
    case unsafe: UnsafeHashedRelation =>
      // keys() trả mỗi dòng một phần tử, còn hàm này đi từng khoá rồi theo chuỗi giá trị
      unsafe.asReadOnlyCopy().valuesWithKeyIndex().map(_.getValue)
    case long: LongHashedRelation =>
      // keys() ở đây mỗi khoá một lần
      val copy = long.asReadOnlyCopy()
      copy.keys().flatMap(key => copy.get(key.getLong(0)))
    case other =>
      throw SparkException.internalError(
        s"Engine native không đọc được ${other.getClass.getSimpleName}")
  }
}
