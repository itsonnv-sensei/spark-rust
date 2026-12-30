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

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.hashing.byteswap32

import org.apache.spark.RangePartitioner
import org.apache.spark.rdd.{PartitionPruningRDD, RDD}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference}
import org.apache.spark.sql.catalyst.expressions.{NullsFirst, SortOrder, UnsafeProjection}
import org.apache.spark.sql.catalyst.expressions.codegen.LazilyGeneratedOrdering
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.ArrayType

/** Dòng biên của RangePartitioning: lấy mẫu như Spark ở driver rồi gửi sang Rust. */
private[sql] object RangeSerde {

  /** `input` là đầu ra của đoạn ghi. Lúc lập kế hoạch chưa có dòng biên. */
  def toProto(
      ordering: Seq[SortOrder],
      input: Seq[Attribute],
      bounds: Seq[InternalRow],
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.RangeBounds] = {
    val (keyErrors, keys) = ordering.partitionMap { order =>
      CollationKeySerde.toKeyProto(order.child, input, registry).map { expression =>
        proto.SortKey.newBuilder()
          .setExpression(expression)
          .setDescending(!order.isAscending)
          .setNullsFirst(order.nullOrdering == NullsFirst)
          .build()
      }
    }
    // Hằng số không bao giờ lỗi nên không cần giữ biểu thức gốc
    val literals = new ExpressionRegistry()
    val (boundErrors, rows) = bounds.partitionMap { bound =>
      val (failed, values) = ordering.indices.partitionMap { i =>
        val dataType = ordering(i).dataType
        val value = if (bound.isNullAt(i)) null else bound.get(i, dataType)
        val literal = CollationKeySerde.bound(value, dataType)
        ExpressionSerde.toProto(literal, Nil, literals).map(_.getLiteral)
      }
      failed.headOption.toLeft(proto.RangeBound.newBuilder().addAllValues(values.asJava).build())
    }
    // Dòng biên là hằng, hằng ARRAY quá dài không gửi được lúc chạy nên để Spark chia
    val errors = keyErrors ++ boundErrors ++ ordering.collect {
      case o if o.dataType.existsRecursively(_.isInstanceOf[ArrayType]) =>
        Fallback(FallbackReason.OPERATOR, "khoá chia khoảng chứa ARRAY")
    }
    if (errors.isEmpty) {
      val range = proto.RangeBounds.newBuilder().addAllKeys(keys.asJava)
      Right(range.addAllBounds(rows.asJava).build())
    } else {
      Left(errors.distinct)
    }
  }

  /**
   * Cùng các bước với hàm dựng của RangePartitioner. `rows` phải giống đầu vào shuffle của Spark,
   * kể cả thứ tự dòng.
   */
  def sample(
      partitions: Int,
      sortingExpressions: Seq[SortOrder],
      output: Seq[Attribute],
      rows: RDD[InternalRow]): Array[InternalRow] = {
    if (partitions <= 1) {
      return Array.empty
    }
    val keys = rows.mapPartitionsInternal { iterator =>
      val projection = UnsafeProjection.create(sortingExpressions.map(_.child), output)
      iterator.map(row => projection(row).copy(): InternalRow)
    }
    implicit val ordering: LazilyGeneratedOrdering = new LazilyGeneratedOrdering(
      sortingExpressions.zipWithIndex.map { case (order, i) =>
        order.copy(child = BoundReference(i, order.dataType, order.nullable))
      })
    val pointsPerPartition = SQLConf.get.rangeExchangeSampleSizePerPartition
    val sampleSize = math.min(pointsPerPartition.toDouble * partitions, 1e6)
    val perPartition = math.ceil(3.0 * sampleSize / keys.partitions.length).toInt
    val (numItems, sketched) =
      RangePartitioner.sketch[InternalRow](keys, perPartition, legacyRddIdSeed = false)
    if (numItems == 0L) {
      return Array.empty
    }
    val fraction = math.min(sampleSize / math.max(numItems, 1L), 1.0)
    val candidates = mutable.ArrayBuffer.empty[(InternalRow, Float)]
    val imbalanced = mutable.Set.empty[Int]
    sketched.foreach { case (index, count, sampled) =>
      if (fraction * count > perPartition) {
        imbalanced += index
      } else {
        val weight = (count.toDouble / sampled.length).toFloat
        sampled.foreach(key => candidates += ((key, weight)))
      }
    }
    if (imbalanced.nonEmpty) {
      // Partition nhiều dòng hơn hẳn được lấy mẫu lại theo đúng tỉ lệ
      val reSampled = new PartitionPruningRDD(keys, imbalanced.contains)
        .sample(withReplacement = false, fraction, byteswap32(-1).toLong)
        .collect()
      val weight = (1.0 / fraction).toFloat
      candidates ++= reSampled.map(key => (key, weight))
    }
    RangePartitioner.determineBounds[InternalRow](
      candidates, math.min(partitions, candidates.size))
  }
}
