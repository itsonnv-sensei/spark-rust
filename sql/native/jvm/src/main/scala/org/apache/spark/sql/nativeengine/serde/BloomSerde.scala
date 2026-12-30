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

import java.nio.ByteBuffer

import scala.util.Try

import com.google.protobuf.ByteString

import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, Expression}
import org.apache.spark.sql.catalyst.expressions.{Literal, XxHash64}
import org.apache.spark.sql.catalyst.expressions.ExprUtils
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateFunction, BloomFilterAggregate}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Bộ lọc bloom lúc chạy: `might_contain` và `bloom_filter_agg`. */
private[serde] object BloomSerde {

  // Bộ lọc lớn hơn mức này (128 MB) để JVM giữ
  private val MaxWords = 1 << 24
  // Số hàm băm cùng phiên bản được gói trong một số 32 bit
  private val MaxHashes = 1 << 20

  /** Tham số gửi cho Rust: số từ và số hàm băm kèm phiên bản. */
  case class Parameters(words: Int, encoded: Int, argument: Expression)

  private def reject(expr: Expression): Fallback =
    Fallback(FallbackReason.EXPRESSION, expr.prettyName)

  /**
   * Bộ lọc không đi qua đường hằng thông thường, để kích thước của nó không làm nhỏ batch. Bộ
   * lọc lạ hoặc hỏng thì JVM tính.
   */
  def mightContain(
      expr: BloomFilterMightContain,
      registry: ExpressionRegistry,
      builder: proto.Expression.Builder,
      convert: Expression => Either[Fallback, proto.Expression])
      : Either[Fallback, proto.Expression.Builder] = {
    val filter: Either[Fallback, Any] = expr.bloomFilterExpression match {
      case ScalarSubqueryValue(subquery, field) =>
        registry.subqueryValue.map(values => field(values(subquery))).toRight(reject(expr))
      case Literal(value, _) => Right(value)
      case _ => Left(reject(expr))
    }
    for {
      value <- filter
      literal <- value match {
        case null => Right(proto.Literal.getDefaultInstance)
        case bytes: Array[Byte] if readable(bytes) =>
          Right(proto.Literal.newBuilder().setBytes(ByteString.copyFrom(bytes)).build())
        case _ => Left(reject(expr))
      }
      _ <- Either.cond(expr.valueExpression.dataType == LongType, (), reject(expr))
      child <- convert(expr.valueExpression)
      binary <- TypeSerde.toProto(BinaryType)
    } yield {
      val constant = proto.Expression.newBuilder()
        .setId(registry.register(Literal(null, BinaryType)))
        .setType(binary)
        .setLiteral(literal)
      builder.setScalarFunction(proto.ScalarFunction.newBuilder()
        .setFunction(proto.ScalarFunction.Function.BLOOM_MIGHT_CONTAIN)
        .setMode(proto.EvalMode.LEGACY)
        .addArgs(constant)
        .addArgs(child))
    }
  }

  /** Phiên bản 1 đến 3 và đủ số từ đã khai báo, như `BloomFilter.readFrom` cần. */
  private def readable(bytes: Array[Byte]): Boolean = bytes.length >= 12 && {
    val buffer = ByteBuffer.wrap(bytes)
    val header = buffer.getInt(0) match {
      case 1 => 12
      case 2 | 3 => 16
      case _ => 0
    }
    header > 0 && bytes.length >= header && {
      val words = buffer.getInt(header - 4)
      val hashes = buffer.getInt(4)
      words > 0 && words <= (bytes.length - header) / 8 && hashes > 0 && hashes < MaxHashes
    }
  }

  def handles(function: AggregateFunction): Boolean =
    function.isInstanceOf[BloomFilterAggregate]

  /** Tham số như `createAggregationBuffer`. Left khi phải để JVM giữ bộ lọc. */
  def plan(aggregate: BloomFilterAggregate): Either[Fallback, Parameters] = {
    val supportedType = aggregate.child.dataType match {
      case LongType | IntegerType | ShortType | ByteType => true
      case _: StringType => true
      case _ => false
    }
    // XxHash64 không báo lỗi nên chỉ cần xét các con của nó
    val safe = aggregate.child match {
      case hash: XxHash64 => hash.children.forall(ExprUtils.canEvaluateUnconditionally)
      case other => ExprUtils.canEvaluateUnconditionally(other)
    }
    // Bộ lọc gấp lại lúc trả kết quả chỉ có bản Java
    if (!supportedType || !safe || aggregate.foldToFpp.isDefined) {
      Left(reject(aggregate))
    } else {
      Try(parameters(aggregate)).toOption.flatten.toRight(reject(aggregate))
    }
  }

  private def parameters(aggregate: BloomFilterAggregate): Option[Parameters] = {
    val conf = SQLConf.get
    def number(expr: Expression, max: => Long): Long = {
      val n = expr.eval().asInstanceOf[Number].longValue
      if (aggregate.capped) math.min(n, max) else n
    }
    val items = number(aggregate.estimatedNumItemsExpression,
      conf.getConf(SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS))
    val bits = number(aggregate.numBitsExpression,
      conf.getConf(SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_BITS))
    val version = conf.getConf(SQLConf.LEGACY_BLOOM_FILTER_AGGREGATE_VERSION).toString.toInt
    val words = math.ceil(bits / 64.0).toLong
    // Cùng công thức với BloomFilter.optimalNumOfHashFunctions
    val hashes = math.max(1L, math.round(bits.toDouble / items * math.log(2)))
    val supported = items > 0 && bits > 0 && words <= MaxWords && hashes < MaxHashes &&
      version >= 1 && version <= 3
    Option.when(supported) {
      Parameters(words.toInt, (hashes.toInt << 2) | version, aggregate.child)
    }
  }
}
