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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, CounterDiffBase, Expression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.types.DataType

/**
 * Tính lại evaluateExpression của counter_diff để JVM ném đúng lỗi của Spark.
 * Con là giá trị Rust gửi, theo thứ tự của `parameters`.
 */
private[serde] case class CounterDiffReplay(
    children: Seq[Expression],
    parameters: Seq[AttributeReference],
    body: Expression)
  extends Expression with CodegenFallback {

  override def dataType: DataType = body.dataType

  override def nullable: Boolean = true

  override def eval(input: InternalRow): Any = {
    val values = parameters.map(_.exprId).zip(children).toMap
    body.transform {
      case attribute: AttributeReference => values.getOrElse(attribute.exprId, attribute)
    }.eval(input)
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): CounterDiffReplay =
    copy(children = newChildren)
}

private[serde] object CounterDiffReplay {

  def apply(diff: CounterDiffBase): CounterDiffReplay = {
    // Vùng đệm xếp giá trị cũ trước, Rust gửi giá trị của dòng hiện tại trước
    val parameters = diff.aggBufferAttributes.grouped(2).flatMap(_.reverse).toSeq
    CounterDiffReplay(parameters, parameters, diff.evaluateExpression)
  }
}
