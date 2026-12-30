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

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.aggregate.CountMinSketchAgg
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason}
import org.apache.spark.sql.types._

/** Tham số của `count_min_sketch` gửi cho Rust. */
private[serde] object CountMinSerde {

  // Số ô đếm lớn nhất của một bản phác, bằng MAX_CELLS của Rust
  private val MaxCells = 1L << 20

  /** `seed` đi trong expression_id, `shape` là số hàng dịch trái 24 bit cộng số cột. */
  case class Parameters(argument: Expression, seed: Int, shape: Int)

  /** Tham số như `createAggregationBuffer`. Left khi phải để Spark tính. */
  def plan(sketch: CountMinSketchAgg): Either[Fallback, Parameters] = {
    // Chuỗi có collation hay CHAR, VARCHAR làm Spark báo lỗi nên chỉ nhận đúng StringType
    val supported = sketch.child.dataType match {
      case _: IntegralType | BinaryType | _: TimeType | StringType => true
      case _ => false
    }
    if (!supported) {
      Left(Fallback(FallbackReason.DATA_TYPE, sketch.prettyName))
    } else {
      val eps = sketch.epsExpression.eval().asInstanceOf[Double]
      val confidence = sketch.confidenceExpression.eval().asInstanceOf[Double]
      val seed = sketch.seedExpression.eval().asInstanceOf[Number].intValue
      // Cùng công thức với CountMinSketchImpl
      val width = math.ceil(2 / eps).toInt
      val depth = math.ceil(-math.log1p(-confidence) / math.log(2)).toInt
      if (width < 1 || depth < 1 || width.toLong * depth > MaxCells || depth > 127) {
        Left(Fallback(FallbackReason.EXPRESSION, sketch.prettyName))
      } else {
        Right(Parameters(sketch.child, seed, (depth << 24) | width))
      }
    }
  }
}
