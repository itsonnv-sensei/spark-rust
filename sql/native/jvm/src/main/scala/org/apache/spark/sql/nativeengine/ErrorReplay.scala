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

import java.math.{BigDecimal => JBigDecimal, BigInteger}

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.nativeengine.proto.{Literal => ProtoLiteral}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Ném lại lỗi của Spark cho một dòng mà Rust báo lỗi, theo mục 6 của HO_TRO.md.
 *
 * Rust chỉ gửi giá trị của các biểu thức con. Biểu thức gốc được tính lại với các giá trị đó, nên
 * điều kiện lỗi, thông điệp và vị trí trong câu truy vấn đều do chính Spark tạo ra.
 */
private[sql] object ErrorReplay {

  def raise(original: Expression, operands: Seq[ProtoLiteral]): Nothing = {
    if (operands.length != original.children.length) {
      throw SparkException.internalError(s"Engine Rust gửi ${operands.length} giá trị cho " +
        s"biểu thức có ${original.children.length} con: ${original.sql}")
    }
    val literals = original.children.zip(operands).map { case (child, operand) =>
      Literal(toCatalyst(operand, child.dataType), child.dataType)
    }
    val value = original.withNewChildren(literals).eval()
    // Tới được đây nghĩa là hai bên hiểu biểu thức khác nhau.
    throw SparkException.internalError(s"Engine Rust báo lỗi ở biểu thức ${original.sql} với " +
      s"giá trị ${literals.mkString(", ")}, nhưng Spark tính ra $value")
  }

  /** Đổi giá trị trong protobuf sang dạng Spark dùng bên trong. */
  def toCatalyst(literal: ProtoLiteral, dataType: DataType): Any = {
    import ProtoLiteral.ValueCase._
    (literal.getValueCase, dataType) match {
      case (VALUE_NOT_SET, _) => null
      case (BOOLEAN, BooleanType) => literal.getBoolean
      case (INTEGRAL, ByteType) => literal.getIntegral.toByte
      case (INTEGRAL, ShortType) => literal.getIntegral.toShort
      case (INTEGRAL, IntegerType | DateType) => literal.getIntegral.toInt
      case (INTEGRAL, LongType | TimestampType | TimestampNTZType) => literal.getIntegral
      case (FLOAT, FloatType) => literal.getFloat
      case (DOUBLE, DoubleType) => literal.getDouble
      case (BYTES, _: StringType) => UTF8String.fromBytes(literal.getBytes.toByteArray)
      case (BYTES, BinaryType) => literal.getBytes.toByteArray
      case (BYTES, DecimalType.Fixed(precision, scale)) =>
        val unscaled = new BigInteger(literal.getBytes.toByteArray)
        Decimal(new JBigDecimal(unscaled, scale), precision, scale)
      case (value, _) =>
        throw SparkException.internalError(
          s"Engine Rust gửi giá trị $value cho kiểu ${dataType.catalogString}")
    }
  }
}
