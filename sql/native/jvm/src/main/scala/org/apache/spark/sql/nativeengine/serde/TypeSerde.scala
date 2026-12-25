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

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Đổi kiểu dữ liệu của Spark sang protobuf, theo mục 1 của HO_TRO.md. */
private[sql] object TypeSerde {

  def toProto(dataType: DataType): Either[Fallback, proto.DataType] = dataType match {
    case BooleanType => primitive(proto.PrimitiveType.BOOLEAN)
    case ByteType => primitive(proto.PrimitiveType.BYTE)
    case ShortType => primitive(proto.PrimitiveType.SHORT)
    case IntegerType => primitive(proto.PrimitiveType.INT)
    case LongType => primitive(proto.PrimitiveType.LONG)
    case FloatType => primitive(proto.PrimitiveType.FLOAT)
    case DoubleType => primitive(proto.PrimitiveType.DOUBLE)
    // CHAR và VARCHAR là lớp con của StringType nên phải loại trước.
    case _: CharType | _: VarcharType => unsupported(dataType)
    case s: StringType if s.isUTF8BinaryCollation => primitive(proto.PrimitiveType.STRING)
    case s: StringType => Left(Fallback(FallbackReason.COLLATION, s.sql))
    case BinaryType => primitive(proto.PrimitiveType.BINARY)
    case DateType => primitive(proto.PrimitiveType.DATE)
    case TimestampType => primitive(proto.PrimitiveType.TIMESTAMP)
    case TimestampNTZType => primitive(proto.PrimitiveType.TIMESTAMP_NTZ)
    case DecimalType.Fixed(precision, scale) if scale >= 0 =>
      val decimal = proto.DecimalType.newBuilder().setPrecision(precision).setScale(scale)
      Right(proto.DataType.newBuilder().setDecimal(decimal).build())
    case _ => unsupported(dataType)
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
