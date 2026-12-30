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

import java.nio.charset.StandardCharsets.UTF_8

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.{TernaryExpression, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.variant.{SchemaOfVariant, SchemaOfVariantAgg}
import org.apache.spark.sql.nativeengine.{Fallback, proto}
import org.apache.spark.sql.types._
import org.apache.spark.types.variant.Variant
import org.apache.spark.unsafe.types.UTF8String

/**
 * Gộp vùng đệm `current` khi Rust không chắc chắn. `next` là một vùng đệm khác nếu `metadata`
 * null, ngược lại là giá trị VARIANT.
 */
private[sql] case class VariantSchemaStep(
    current: Expression,
    next: Expression,
    metadata: Expression)
  extends TernaryExpression with CodegenFallback {

  override def first: Expression = current
  override def second: Expression = next
  override def third: Expression = metadata
  override def dataType: DataType = BinaryType
  override def nullable: Boolean = false

  private def read(buffer: Array[Byte]): DataType = DataType.fromJson(new String(buffer, UTF_8))

  // Không dùng nullSafeEval vì metadata null là trường hợp hợp lệ
  override def eval(input: InternalRow): Any = {
    val buffer = read(current.eval(input).asInstanceOf[Array[Byte]])
    val value = next.eval(input).asInstanceOf[Array[Byte]]
    val names = metadata.eval(input).asInstanceOf[Array[Byte]]
    val added = if (names == null) {
      read(value)
    } else {
      SchemaOfVariant.schemaOf(new Variant(value, names))
    }
    SchemaOfVariant.mergeSchema(buffer, added).json.getBytes(UTF_8)
  }

  override protected def withNewChildrenInternal(
      newFirst: Expression,
      newSecond: Expression,
      newThird: Expression): VariantSchemaStep =
    copy(current = newFirst, next = newSecond, metadata = newThird)
}

/** Vùng đệm `DataType.json` thành chuỗi kiểu, như `eval` của `SchemaOfVariantAgg`. */
private[sql] case class VariantSchemaText(child: Expression)
  extends UnaryExpression with CodegenFallback {

  override def dataType: DataType = StringType

  override protected def nullSafeEval(input: Any): Any = {
    val schema = DataType.fromJson(new String(input.asInstanceOf[Array[Byte]], UTF_8))
    UTF8String.fromString(SchemaOfVariant.printSchema(schema))
  }

  override protected def withNewChildInternal(newChild: Expression): VariantSchemaText =
    copy(child = newChild)
}

/** `schema_of_variant_agg`, vùng đệm giữ đúng dạng của Spark. */
private[serde] object VariantSchemaSerde {

  /** Biểu thức mà engine nhờ JVM tính khi gộp. */
  def step: Expression = {
    val empty = Literal(null, BinaryType)
    VariantSchemaStep(empty, empty, empty)
  }

  /** Vùng đệm thành kết quả bằng hàm Rust. */
  def evaluate(
      function: SchemaOfVariantAgg,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    val buffer = function.aggBufferAttributes.head
    for {
      argument <- ExpressionSerde.toProto(buffer, state, registry)
      resultType <- TypeSerde.toProto(function.dataType)
    } yield proto.Expression.newBuilder()
      .setId(registry.register(VariantSchemaText(buffer)))
      .setType(resultType)
      .setScalarFunction(proto.ScalarFunction.newBuilder()
        .setFunction(proto.ScalarFunction.Function.SCHEMA_JSON_SQL)
        .setMode(proto.EvalMode.LEGACY)
        .addArgs(argument))
      .build()
  }
}
