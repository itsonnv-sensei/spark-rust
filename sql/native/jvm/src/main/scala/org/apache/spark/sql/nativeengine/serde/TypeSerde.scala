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

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Attribute, RowOrdering}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Đổi kiểu dữ liệu của Spark sang protobuf, theo mục 1 của HO_TRO.md. */
private[sql] object TypeSerde {

  def toProto(dataType: DataType): Either[Fallback, proto.DataType] = dataType match {
    // VOID chỉ có NULL nên mượn cột BOOLEAN
    case BooleanType | NullType => primitive(proto.PrimitiveType.BOOLEAN)
    case ByteType => primitive(proto.PrimitiveType.BYTE)
    case ShortType => primitive(proto.PrimitiveType.SHORT)
    case IntegerType => primitive(proto.PrimitiveType.INT)
    case LongType => primitive(proto.PrimitiveType.LONG)
    case FloatType => primitive(proto.PrimitiveType.FLOAT)
    case DoubleType => primitive(proto.PrimitiveType.DOUBLE)
    // CHAR và VARCHAR là lớp con của StringType nên phải loại trước.
    case _: CharType | _: VarcharType => unsupported(dataType)
    // Biểu thức nào được nhận chuỗi có collation thì do CollationSerde xét
    case _: StringType => primitive(proto.PrimitiveType.STRING)
    case BinaryType => primitive(proto.PrimitiveType.BINARY)
    case DateType => primitive(proto.PrimitiveType.DATE)
    case TimestampType => primitive(proto.PrimitiveType.TIMESTAMP)
    case TimestampNTZType => primitive(proto.PrimitiveType.TIMESTAMP_NTZ)
    case _: YearMonthIntervalType => primitive(proto.PrimitiveType.YEAR_MONTH_INTERVAL)
    case _: DayTimeIntervalType => primitive(proto.PrimitiveType.DAY_TIME_INTERVAL)
    case _: TimeType => primitive(proto.PrimitiveType.TIME)
    case DecimalType.Fixed(precision, scale) if scale >= 0 =>
      val decimal = proto.DecimalType.newBuilder().setPrecision(precision).setScale(scale)
      Right(proto.DataType.newBuilder().setDecimal(decimal).build())
    case ArrayType(elementType, _) =>
      toProto(elementType).map { element =>
        val array = proto.ArrayType.newBuilder().setElement(element)
        proto.DataType.newBuilder().setArray(array).build()
      }
    case MapType(keyType, valueType, _) =>
      for {
        key <- toProto(keyType)
        value <- toProto(valueType)
      } yield {
        val map = proto.MapType.newBuilder().setKey(key).setValue(value)
        proto.DataType.newBuilder().setMap(map).build()
      }
    // Struct không trường nào thì Arrow không giữ được số dòng
    case StructType(fields) if fields.nonEmpty =>
      val (errors, types) = fields.toSeq.partitionMap(field => toProto(field.dataType))
      errors.headOption.toLeft {
        val struct = proto.StructType.newBuilder().addAllFields(types.asJava)
        proto.DataType.newBuilder().setStruct(struct).build()
      }
    case CompositeTypes(parts) =>
      toProto(StructType(parts.map(StructField("", _))))
    case _ => unsupported(dataType)
  }

  /** Chỉ nhận kiểu không lồng nhau, cho phép tính chưa biết so hay băm ARRAY, MAP, STRUCT. */
  def atomic(dataType: DataType): Either[Fallback, proto.DataType] =
    if (isNested(dataType) || CompositeTypes.isComposite(dataType)) {
      unsupported(dataType)
    } else {
      toProto(dataType)
    }

  /** Kiểu engine so và xếp thứ tự được, gồm cả ARRAY và STRUCT không chứa MAP. */
  def comparable(dataType: DataType): Either[Fallback, proto.DataType] =
    if (CollationSerde.unstable(dataType)) {
      Left(Fallback(FallbackReason.COLLATION, dataType.sql))
    } else if (RowOrdering.isOrderable(dataType)) {
      toProto(dataType)
    } else {
      unsupported(dataType)
    }

  def isNested(dataType: DataType): Boolean = dataType match {
    case _: ArrayType | _: MapType | _: StructType => true
    case _ => false
  }

  def toProto(attribute: Attribute): Either[Fallback, proto.Field] =
    toProto(attribute.dataType).map { dataType =>
      proto.Field.newBuilder()
        .setName(attribute.name)
        .setType(dataType)
        .setNullable(attribute.nullable)
        .build()
    }

  private def primitive(value: proto.PrimitiveType): Either[Fallback, proto.DataType] =
    Right(proto.DataType.newBuilder().setPrimitive(value).build())

  private def unsupported(dataType: DataType): Either[Fallback, proto.DataType] =
    Left(Fallback(FallbackReason.DATA_TYPE, dataType.catalogString))
}
