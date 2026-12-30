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

import org.apache.spark.sql.catalyst.expressions.{Cast, EvalMode, Expression}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** CAST giữa các kiểu lồng nhau và từ kiểu lồng nhau sang STRING. */
private[sql] object NestedCastSerde {

  import proto.ScalarFunction.Function

  /** Hai phía cùng là ARRAY, cùng là MAP hoặc cùng là STRUCT. */
  def isNestedPair(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: ArrayType, _: ArrayType) => true
    case (_: MapType, _: MapType) => true
    case (_: StructType, _: StructType) => true
    case _ => false
  }

  /** Lý do trả về Spark của CAST giữa hai kiểu lồng nhau. */
  def check(cast: Cast): Either[Fallback, Unit] = {
    val (from, to) = (cast.child.dataType, cast.dataType)
    Either.cond(cast.evalMode != EvalMode.TRY && supports(from, to), (), fallback(from, to))
  }

  /** CAST sang STRING của kiểu lồng nhau, None khi không phải loại này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case c: Cast if isNested(c.child.dataType) && c.dataType.isInstanceOf[StringType] =>
      val supported = c.dataType == StringType && c.evalMode != EvalMode.TRY &&
        writable(c.child.dataType)
      val legacy = SQLConf.get.getConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING)
      val mode = if (c.evalMode == EvalMode.ANSI) proto.EvalMode.ANSI else proto.EvalMode.LEGACY
      Some(Either.cond(
        supported,
        NativeFunction(Function.NESTED_TO_STRING, mode, escape = "", unit = "", seed = 0L,
          count = if (legacy) 1 else 0, nested = true),
        fallback(c.child.dataType, c.dataType)))
    case _ => None
  }

  private def fallback(from: DataType, to: DataType): Fallback =
    Fallback(FallbackReason.CAST, s"${from.catalogString} sang ${to.catalogString}")

  private def isNested(dataType: DataType): Boolean = dataType match {
    case _: ArrayType | _: MapType | _: StructType => true
    case _ => false
  }

  private def legacyDates: Boolean =
    SQLConf.get.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY

  /** Kiểu viết được thành chuỗi: phần tử số thực để Spark chạy. */
  private def writable(dataType: DataType): Boolean = dataType match {
    case ArrayType(element, _) => writable(element)
    case MapType(key, value, _) => writable(key) && writable(value)
    case StructType(fields) => fields.forall(f => writable(f.dataType))
    case DateType => !legacyDates
    case BooleanType | _: IntegralType | _: DecimalType | BinaryType => true
    case TimestampType | TimestampNTZType | _: StringType => true
    case _ => false
  }

  private def supports(from: DataType, to: DataType): Boolean = (from, to) match {
    case _ if sameType(from, to) => true
    case (ArrayType(a, _), ArrayType(b, _)) => supports(a, b)
    case (a: MapType, b: MapType) =>
      // Khoá có thể trùng sau khi đổi thì Spark áp chính sách khử trùng
      !Cast.containsMapCastThatMayFailOnDuplicateKey(a, b) &&
        supports(a.keyType, b.keyType) && supports(a.valueType, b.valueType)
    case (StructType(a), StructType(b)) =>
      a.length == b.length && a.zip(b).forall(p => supports(p._1.dataType, p._2.dataType))
    case _ => supportsScalar(from, to)
  }

  /** Như bảng CAST vô hướng của ExpressionSerde. */
  private def supportsScalar(from: DataType, to: DataType): Boolean = {
    def isNumber(t: DataType): Boolean = t match {
      case _: IntegralType | FloatType | DoubleType | _: DecimalType => true
      case _ => false
    }
    // CHAR, VARCHAR và collation khác không được nhận làm đích
    val text = to == StringType
    from match {
      case BooleanType | _: IntegralType =>
        isNumber(to) || to == BooleanType || text || to == TimestampType
      case FloatType | DoubleType => isNumber(to) || to == BooleanType || to == TimestampType
      case _: DecimalType =>
        isNumber(to) || to == BooleanType || text || to == TimestampType
      case DateType =>
        (text && !legacyDates) || to == TimestampType || to == TimestampNTZType
      case TimestampType =>
        isNumber(to) || text || to == DateType || to == TimestampNTZType
      case TimestampNTZType => text || to == DateType || to == TimestampType
      case BinaryType => text
      case _: StringType =>
        isNumber(to) || to == BooleanType || to == DateType || to == TimestampType ||
          to == TimestampNTZType || to == BinaryType || text
      case _ => false
    }
  }
}
