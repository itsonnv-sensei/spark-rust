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

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.nativeengine.proto.{Literal => ProtoLiteral}
import org.apache.spark.sql.nativeengine.serde.{CompositeTypes, HostExpression, SequenceSerde}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Ném lại lỗi của Spark cho một dòng mà Rust báo lỗi, theo mục 6 của HO_TRO.md.
 *
 * Tính lại biểu thức gốc với giá trị các biểu thức con do Rust gửi, nên điều kiện lỗi, thông
 * điệp và vị trí đều do Spark tạo ra.
 */
private[sql] object ErrorReplay {

  def raise(original: Expression, operands: Seq[ProtoLiteral]): Nothing = original match {
    case TableInsertOperand(expression, check) =>
      TableInsertOperand.translate(check)(recompute(expression, operands))
    case _ => recompute(original, operands)
  }

  /**
   * Số con đứng đầu và đứng cuối mà Rust không gửi giá trị. Đó là đối tượng đích của Invoke và
   * các hằng Rust không nhận.
   */
  private def unsent(original: Expression): (Int, Int) =
    (if (original.isInstanceOf[Invoke]) 1 else 0, SequenceSerde.keptChildren(original))

  /** Biểu thức gốc đọc các con mà Rust gửi từ một dòng, dùng khi Rust nhờ JVM tính cả batch. */
  def bind(original: Expression): HostExpression = original match {
    case TableInsertOperand(expression, check) =>
      val HostExpression(body, types) = bind(expression)
      HostExpression(check.withNewChildren(Seq(body)), types)
    case _ =>
      val (skipped, kept) = unsent(original)
      val children = original.children
      val sent = children.slice(skipped, children.length - kept)
      val columns = sent.zipWithIndex.map { case (child, i) =>
        BoundReference(i, child.dataType, nullable = true)
      }
      HostExpression(
        original.withNewChildren(
          children.take(skipped) ++ columns ++ children.takeRight(kept)),
        sent.map(_.dataType))
  }

  private def recompute(original: Expression, operands: Seq[ProtoLiteral]): Nothing = {
    val (skipped, kept) = unsent(original)
    if (operands.length != original.children.length - kept - skipped) {
      throw SparkException.internalError(s"Engine Rust gửi ${operands.length} giá trị cho " +
        s"biểu thức có ${original.children.length} con: ${original.sql}")
    }
    val data = original.children.drop(skipped).zip(operands).map { case (child, operand) =>
      Literal(toCatalyst(operand, child.dataType), child.dataType)
    }
    val literals =
      original.children.take(skipped) ++ data ++ original.children.takeRight(kept)
    val replayed = original.withNewChildren(literals)
    SequenceSerde.raiseAsGenerated(replayed)
    val value = replayed.eval()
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
      case (INTEGRAL, IntegerType | DateType | _: YearMonthIntervalType) =>
        literal.getIntegral.toInt
      case (INTEGRAL, LongType | TimestampType | TimestampNTZType | _: DayTimeIntervalType |
          _: TimeType) => literal.getIntegral
      case (FLOAT, FloatType) => literal.getFloat
      case (DOUBLE, DoubleType) => literal.getDouble
      case (BYTES, _: StringType) => UTF8String.fromBytes(literal.getBytes.toByteArray)
      case (BYTES, BinaryType) => literal.getBytes.toByteArray
      case (BYTES, DecimalType.Fixed(precision, scale)) =>
        val unscaled = new BigInteger(literal.getBytes.toByteArray)
        Decimal(new JBigDecimal(unscaled, scale), precision, scale)
      case (ITEMS, ArrayType(elementType, _)) => toArray(literal, elementType)
      case (ITEMS, MapType(keyType, valueType, _)) if literal.getItems.getValuesCount == 2 =>
        new ArrayBasedMapData(
          toArray(literal.getItems.getValues(0), keyType),
          toArray(literal.getItems.getValues(1), valueType))
      case (ITEMS, StructType(fields)) if literal.getItems.getValuesCount == fields.length =>
        InternalRow.fromSeq(literal.getItems.getValuesList.asScala.zip(fields).map {
          case (value, field) => toCatalyst(value, field.dataType)
        }.toSeq)
      case (ITEMS, CompositeTypes(types)) =>
        val parts = toCatalyst(literal, StructType(types.map(StructField("", _))))
        CompositeTypes.join(dataType, parts.asInstanceOf[InternalRow])
      case (value, _) =>
        throw SparkException.internalError(
          s"Engine Rust gửi giá trị $value cho kiểu ${dataType.catalogString}")
    }
  }

  private def toArray(literal: ProtoLiteral, elementType: DataType): GenericArrayData =
    new GenericArrayData(
      literal.getItems.getValuesList.asScala.map(toCatalyst(_, elementType)).toArray[Any])
}
