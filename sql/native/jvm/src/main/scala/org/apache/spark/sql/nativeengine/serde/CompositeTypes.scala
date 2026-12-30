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
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, VariantVal}

/**
 * INTERVAL lịch, timestamp nano giây và VARIANT, engine giữ chúng dưới dạng STRUCT.
 * Biểu thức nào chạy được bằng Rust phải kê ở `permits`.
 */
private[sql] object CompositeTypes {

  /** Kiểu các trường, theo đúng thứ tự mà ColumnVector của Spark đọc. */
  def unapply(dataType: DataType): Option[Seq[DataType]] = dataType match {
    case CalendarIntervalType => Some(Seq(IntegerType, IntegerType, LongType))
    case _: TimestampNTZNanosType | _: TimestampLTZNanosType => Some(Seq(LongType, ShortType))
    case _: VariantType => Some(Seq(BinaryType, BinaryType))
    case _ => None
  }

  /** Tách một giá trị khác null của Spark thành các trường. */
  def split(value: Any): Option[InternalRow] = value match {
    case v: CalendarInterval => Some(InternalRow(v.months, v.days, v.microseconds))
    case v: TimestampNanosVal => Some(InternalRow(v.epochMicros, v.nanosWithinMicro))
    case v: VariantVal => Some(InternalRow(v.getValue, v.getMetadata))
    case _ => None
  }

  /** Ghép các trường thành giá trị của Spark, ngược với `split`. */
  def join(dataType: DataType, parts: InternalRow): Any = dataType match {
    case CalendarIntervalType =>
      new CalendarInterval(parts.getInt(0), parts.getInt(1), parts.getLong(2))
    case _: VariantType => new VariantVal(parts.getBinary(0), parts.getBinary(1))
    case _ => TimestampNanosVal.fromParts(parts.getLong(0), parts.getShort(1))
  }

  def isComposite(dataType: DataType): Boolean = unapply(dataType).isDefined

  /** Có một trong các kiểu này ở bất kỳ tầng lồng nào. */
  def contains(dataType: DataType): Boolean = dataType.existsRecursively(isComposite)

  /** Kiểu STRUCT mà engine thật sự giữ, dùng khi không cần đúng ngữ nghĩa của Spark. */
  def physical(dataType: DataType): DataType = dataType match {
    case CompositeTypes(parts) =>
      StructType(parts.zipWithIndex.map { case (part, i) => StructField(s"c$i", part) })
    case ArrayType(element, nullable) => ArrayType(physical(element), nullable)
    case MapType(key, value, nullable) => MapType(physical(key), physical(value), nullable)
    case StructType(fields) =>
      StructType(fields.map(f => f.copy(dataType = physical(f.dataType))))
    case other => other
  }

  /** Biểu thức không dính tới các kiểu này, hoặc coi chúng là STRUCT thì vẫn đúng. */
  def permits(expr: Expression): Boolean = {
    val involved = contains(expr.dataType) || expr.children.exists(c => contains(c.dataType))
    !involved || (expr match {
      case _: Attribute | _: NamedLambdaVariable | _: Literal => true
      case ScalarSubqueryValue(_, _) => true
      case _: IsNull | _: IsNotNull | _: Coalesce | _: If | _: CaseWhen => true
      // Chỉ timestamp nano giây xếp được, thứ tự của nó là micro giây rồi tới nano giây
      case _: BinaryComparison | _: In | _: InSet => true
      case e if CalendarIntervalSerde.isSingleHash(e) => true
      case _: Murmur3Hash | _: CollationAwareMurmur3Hash | _: XxHash64 =>
        expr.children.forall(c => hashesAsStruct(c.dataType))
      case _: CreateNamedStruct | _: CreateArray | _: CreateMap | _: GetStructField => true
      case _: GetArrayItem | _: GetArrayStructFields | _: GetMapValue | _: ElementAt => true
      case _: Size | _: Slice | _: Reverse | _: Concat | _: Flatten | _: ArrayRepeat => true
      // Bước là hằng thì gửi dưới dạng tham số của hàm, xem SequenceSerde
      case TimestampAddInterval(_, _: Literal, _, _) => true
      case e: Sequence => !contains(e.dataType) && e.stepOpt.forall(_.isInstanceOf[Literal])
      case _: MapKeys | _: MapValues | _: MapEntries => true
      case _: ArrayTransform | _: ArrayFilter | _: ArrayExists | _: ArrayForAll => true
      case other => hasFunction(other)
    })
  }

  /** Hàm riêng của từng kiểu đã có bản Rust. */
  private def hasFunction(expr: Expression): Boolean =
    TimestampNanosSerde.toFunction(expr)
      .orElse(VariantMoreSerde.toFunction(expr))
      .orElse(VariantSerde.toFunction(expr))
      .orElse(VariantGetSerde.toFunction(expr))
      .orElse(CalendarIntervalSerde.toFunction(expr))
      .orElse(TimeFormatSerde.toFunction(expr))
      .exists(_.isRight)

  /** INTERVAL lịch được Spark băm từ trường cuối lên, VARIANT thì không băm được. */
  private def hashesAsStruct(dataType: DataType): Boolean = !dataType.existsRecursively {
    case CalendarIntervalType | _: VariantType => true
    case _ => false
  }
}
