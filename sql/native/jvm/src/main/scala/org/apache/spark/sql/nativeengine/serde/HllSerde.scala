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

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.aggregate.HyperLogLogPlusPlus
import org.apache.spark.sql.nativeengine.{Fallback, proto}
import org.apache.spark.sql.types.LongType

/** Bước trả kết quả của approx_count_distinct. */
private[serde] object HllSerde {

  /** Ước lượng từ các cột đệm đã gộp xong. */
  def estimate(
      hll: HyperLogLogPlusPlus,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    val (errors, words) = hll.aggBufferAttributes
      .partitionMap(ExpressionSerde.toProto(_, state, registry))
    // Cùng công thức số bit địa chỉ với HyperLogLogPlusPlusHelper
    val precision = math.ceil(2.0d * math.log(1.106d / hll.relativeSD) / math.log(2.0d)).toInt
    errors.headOption.toLeft(()).flatMap(_ => TypeSerde.toProto(LongType)).map { resultType =>
      proto.Expression.newBuilder()
        .setId(registry.register(hll))
        .setType(resultType)
        .setHllEstimate(
          proto.HllEstimate.newBuilder().addAllWords(words.asJava).setPrecision(precision))
        .build()
    }
  }
}
