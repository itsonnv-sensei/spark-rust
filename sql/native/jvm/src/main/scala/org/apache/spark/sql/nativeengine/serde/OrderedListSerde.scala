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

import org.apache.spark.sql.catalyst.expressions.{CreateNamedStruct, Descending, Expression}
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, If, IsNotNull, Literal, NullsFirst}
import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._

/**
 * `WITHIN GROUP (ORDER BY cột khác)`: vùng đệm của Spark giữ STRUCT gồm giá trị rồi tới các khoá.
 * Engine gom đúng STRUCT đó và chỉ sắp lúc trả kết quả.
 */
private[serde] object OrderedListSerde {

  /**
   * Đối số gửi cho hàm gom. None khi có khoá engine chưa so được hoặc khoá có thể lỗi, vì Spark
   * chỉ tính khoá ở dòng được gom.
   */
  def argument(
      child: Expression,
      orders: Seq[SortOrder],
      ignoreNulls: Boolean): Option[Expression] = {
    val supported = orders.forall { order =>
      comparable(order.child.dataType) && ExprUtils.canEvaluateUnconditionally(order.child)
    }
    if (!supported) {
      None
    } else {
      // Tên trường giống bufferElementType của CollectWithOrdering
      val fields = Seq(Literal("value"), child) ++ orders.zipWithIndex.flatMap {
        case (order, i) => Seq(Literal(s"sortOrderValue[$i]"), order.child)
      }
      val element = CreateNamedStruct(fields)
      Some(if (ignoreNulls && child.nullable) {
        If(IsNotNull(child), element, Literal(null, element.dataType))
      } else {
        element
      })
    }
  }

  /** Chiều sắp và vị trí null của từng khoá, theo thứ tự. */
  def addKeys(result: proto.BufferResult.Builder, orders: Seq[SortOrder]): Unit =
    orders.foreach { order =>
      result.addOrderKeys(proto.BufferResult.OrderKey.newBuilder()
        .setDescending(order.direction == Descending)
        .setNullsFirst(order.nullOrdering == NullsFirst))
    }

  // Chuỗi có collation khác nhị phân đã bị TypeSerde từ chối
  private def comparable(dataType: DataType): Boolean = dataType match {
    case BooleanType | BinaryType | DateType | TimestampType | TimestampNTZType => true
    case _: StringType | _: DecimalType => true
    case _: IntegralType | FloatType | DoubleType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case _ => false
  }
}
