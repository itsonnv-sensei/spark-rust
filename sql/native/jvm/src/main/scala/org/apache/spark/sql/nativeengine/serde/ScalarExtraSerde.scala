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

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.StringUtils
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.types.{ByteArray, UTF8String}

/** Hàm trên BINARY, bitmap, vectơ và vài hàm số. Phải đứng trước nhóm hàm chuỗi. */
private[sql] object ScalarExtraSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  private val BitmapBytes = BitmapExpressionUtils.NUM_BYTES.toLong

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StaticInvoke => staticFunction(e)
    case e: Substring if e.str.dataType == BinaryType => native(BINARY_SUBSTRING)
    case e: Overlay if e.dataType == BinaryType => native(BINARY_OVERLAY)
    case e: Reverse if e.dataType == BinaryType => native(BINARY_REVERSE)
    case e: Like => foldedLike(e)
    case e: Truncate if isConstantScale(e) =>
      val mode = if (e.ansiEnabled) proto.EvalMode.ANSI else proto.EvalMode.LEGACY
      native(TRUNCATE_NUMBER, mode)
    case e: Gcd => native(GCD, if (e.ansiEnabled) proto.EvalMode.ANSI else proto.EvalMode.LEGACY)
    case e: Lcm => native(LCM, if (e.ansiEnabled) proto.EvalMode.ANSI else proto.EvalMode.LEGACY)
    case _: BitmapAnd => native(BITMAP_AND)
    case _: BitmapOr => native(BITMAP_OR)
    case _: BitmapXor => native(BITMAP_XOR)
    case _: BitmapAndNot => native(BITMAP_ANDNOT)
    case _ => None
  }

  /** Số byte mỗi dòng của hàm có kết quả dài cố định, dùng để chia batch. */
  def resultBytes(expr: Expression): Option[Long] = expr match {
    case _: BitmapAnd | _: BitmapOr | _: BitmapXor | _: BitmapAndNot => Some(BitmapBytes)
    case e: StaticInvoke if e.staticObject == classOf[ByteArray] =>
      e.arguments match {
        case Seq(_, Literal(length: Int, _), _) => Some(math.max(0L, length))
        case _ => None
      }
    case _ => None
  }

  /** Lớp và tên hàm phải cùng khớp, vì nhiều lớp dùng trùng tên. */
  private def staticFunction(expr: StaticInvoke): FunctionSerde.Selected = {
    val owner = expr.staticObject
    val name = expr.functionName
    if (owner == classOf[ByteArrayMethods]) {
      name match {
        case "contains" => native(CONTAINS)
        case "startsWith" => native(STARTS_WITH)
        case "endsWith" => native(ENDS_WITH)
        case _ => None
      }
    } else if (owner == classOf[ByteArray]) {
      name match {
        case "lpad" => native(BINARY_LPAD)
        case "rpad" => native(BINARY_RPAD)
        case _ => None
      }
    } else if (owner == classOf[BitmapExpressionUtils]) {
      name match {
        case "bitmapBucketNumber" => native(BITMAP_BUCKET_NUMBER)
        case "bitmapBitPosition" => native(BITMAP_BIT_POSITION)
        case "bitmapCount" => native(BITMAP_COUNT)
        case _ => None
      }
    } else if (owner == classOf[VectorFunctionImplUtils]) {
      name match {
        case "vectorCosineSimilarity" => vector(VECTOR_COSINE_SIMILARITY)
        case "vectorInnerProduct" => vector(VECTOR_INNER_PRODUCT)
        case "vectorL2Distance" => vector(VECTOR_L2_DISTANCE)
        case "vectorNorm" => vector(VECTOR_NORM)
        case "vectorNormalize" => vector(VECTOR_NORMALIZE)
        case _ => None
      }
    } else if (owner == classOf[ExpressionImplUtils] && name == "jaroWinklerSimilarity") {
      native(JARO_WINKLER)
    } else {
      None
    }
  }

  /** ilike thành like với mẫu lower(hằng). Tính mẫu ngay ở driver bằng đúng mã của Spark. */
  private def foldedLike(expr: Like): FunctionSerde.Selected = expr.right match {
    case lower @ Lower(Literal(_: UTF8String, _)) if !expr.escapeChar.isSurrogate =>
      lower.eval() match {
        case value: UTF8String if value.isValid &&
            Try(StringUtils.escapeLikeRegex(value.toString, expr.escapeChar)).isSuccess =>
          val pattern = Literal.create(value, lower.dataType)
          Some(Right(NativeFunction(LIKE, proto.EvalMode.LEGACY,
            escape = expr.escapeChar.toString, unit = "", seed = 0L,
            args = Some(Seq(expr.left, pattern)))))
        case _ => None
      }
    case _ => None
  }

  /** Cùng điều kiện với round: số chữ số là hằng và nằm trong khoảng Rust tính giống Java. */
  private def isConstantScale(expr: Truncate): Boolean = expr.scale match {
    case Literal(digits: Int, IntegerType) =>
      expr.child.dataType match {
        case DecimalType.Fixed(precision, scale) if digits < 0 =>
          math.max(precision - scale + 1L, 1L - digits) <= DecimalType.MAX_PRECISION
        case FloatType | DoubleType => digits >= -400 && digits <= 300
        case _ => digits >= -400
      }
    case _ => false
  }

  private def native(
      function: Function,
      mode: proto.EvalMode = proto.EvalMode.LEGACY): FunctionSerde.Selected =
    Some(Right(NativeFunction(function, mode, escape = "", unit = "", seed = 0L)))

  /** Đối số có ARRAY nên phải đánh dấu là kiểu lồng nhau. */
  private def vector(function: Function): FunctionSerde.Selected =
    Some(Right(NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "",
      seed = 0L, nested = true)))
}
