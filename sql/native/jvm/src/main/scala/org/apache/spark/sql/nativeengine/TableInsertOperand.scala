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

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.catalyst.expressions.{Cast, CheckOverflowInTableInsert}
import org.apache.spark.sql.catalyst.expressions.{Expression, UnaryExpression, Unevaluable}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.DataType

/**
 * Biểu thức nằm trong phép ép kiểu của lệnh ghi bảng. Spark đổi mọi lỗi số học ở đó, kể cả của
 * biểu thức con, thành lỗi ghi bảng.
 */
private[sql] case class TableInsertOperand(child: Expression, check: CheckOverflowInTableInsert)
  extends UnaryExpression with Unevaluable {

  override def dataType: DataType = child.dataType

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

private[sql] object TableInsertOperand {

  def translate(check: CheckOverflowInTableInsert)(raise: => Nothing): Nothing =
    try raise catch {
      case e: SparkArithmeticException => check.child match {
        case cast: Cast => throw QueryExecutionErrors.castingCauseOverflowErrorInTableInsert(
          cast.child.dataType, cast.dataType, check.columnName)
        case _ => throw e
      }
    }

  /**
   * Biểu thức xuất hiện nhiều lần thì Spark tính trước ở ngoài phần đổi lỗi, nên người dùng thấy
   * lỗi gốc.
   */
  def sharesCast(expressions: Seq[Expression]): Boolean = {
    def computed(roots: Seq[Expression]): Seq[Expression] =
      roots.flatMap(_.collect { case e if e.children.nonEmpty => e.canonicalized })
    val checked = computed(expressions.flatMap(_.collect {
      case CheckOverflowInTableInsert(cast: Cast, _) => cast
    })).toSet
    checked.nonEmpty &&
      computed(expressions).groupBy(identity).exists { case (e, uses) =>
        uses.length > 1 && checked.contains(e)
      }
  }
}
