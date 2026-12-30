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

package org.apache.spark.sql.execution.window

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, MutableProjection}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction

/**
 * Cầu nối tới các lớp chỉ dùng được trong gói window của Spark, để engine dùng đúng
 * `AggregateProcessor` mà WindowExec dùng.
 */
private[sql] class NativeWindowProcessor(
    function: AggregateFunction,
    filter: Option[Expression],
    input: Seq[Attribute]) {

  private val processor = AggregateProcessor(
    Array[Expression](function),
    0,
    input,
    (expressions, schema) => MutableProjection.create(expressions, schema),
    Array(filter))

  def initialize(size: Int): Unit = processor.initialize(size)

  def update(row: InternalRow): Unit = processor.update(row)

  def evaluate(target: InternalRow): Unit = processor.evaluate(target)
}

private[sql] object NativeWindowProcessor {

  /** Spark có thể tính hàm này bằng cây phân đoạn. */
  def segmentTreeEligible(function: AggregateFunction): Boolean =
    WindowSegmentTree.isEligible(function)
}
