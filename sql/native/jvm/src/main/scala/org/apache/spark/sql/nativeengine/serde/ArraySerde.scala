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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.CodeGenerator
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Hàm trên ARRAY và map_sort. */
private[sql] object ArraySerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /**
   * None khi biểu thức không thuộc nhóm này. Phải đứng trước hàm chuỗi vì concat và reverse
   * dùng chung lớp biểu thức.
   */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: ArrayContains => comparing(ARRAY_CONTAINS, e, e.right.dataType)
    case e: ArrayPosition => comparing(ARRAY_POSITION, e, e.right.dataType)
    case e: ArrayMin => comparing(ARRAY_MIN, e, e.dataType)
    case e: ArrayMax => comparing(ARRAY_MAX, e, e.dataType)
    case e: ArrayRemove => comparing(ARRAY_REMOVE, e, e.right.dataType)
    case e: ArraysOverlap => comparing(ARRAYS_OVERLAP, e, elementType(e.left))
    case e: ArrayDistinct => comparing(ARRAY_DISTINCT, e, elementType(e.child))
    case e: ArrayUnion => comparing(ARRAY_UNION, e, elementType(e.left))
    case e: ArrayIntersect => comparing(ARRAY_INTERSECT, e, elementType(e.left))
    case e: ArrayExcept => comparing(ARRAY_EXCEPT, e, elementType(e.left))
    case e: SortArray => sortArray(e)
    case e: ArrayJoin => arrayJoin(e)
    case _: Slice => accept(ARRAY_SLICE, expr)
    case e: Reverse if isArray(e.dataType) => accept(ARRAY_REVERSE, expr)
    case e: Concat if isArray(e.dataType) =>
      accept(ARRAY_CONCAT, expr, e.children.forall(c => sameType(c.dataType, e.dataType)))
    case _: Flatten => accept(ARRAY_FLATTEN, expr)
    case _: ArrayRepeat => accept(ARRAY_REPEAT, expr)
    case e: ArrayInsert =>
      accept(ARRAY_INSERT, expr, count = if (e.legacyNegativeIndex) 1 else 0)
    // array_compact được Spark thay bằng filter với đúng điều kiện khác null
    case ArrayFilter(child, LambdaFunction(IsNotNull(used: NamedLambdaVariable),
        Seq(bound: NamedLambdaVariable), _)) if used.exprId == bound.exprId =>
      accept(ARRAY_COMPACT, expr, args = Some(Seq(child)))
    case e: ArraysZip => accept(ARRAYS_ZIP, expr, e.children.nonEmpty)
    case e: MapSort => mapSort(e)
    case _ => None
  }

  /** Phép cần so sánh giá trị. MAP không so được nên để Spark chạy. */
  private def comparing(
      function: Function,
      expr: Expression,
      compared: DataType): FunctionSerde.Selected =
    accept(function, expr, !compared.existsRecursively(_.isInstanceOf[MapType]))

  /** Mã Spark sinh ra đọc giá trị null kiểu nguyên thuỷ thành 0, bản thông dịch giữ null. */
  private def mapSort(expr: MapSort): FunctionSerde.Selected = {
    val conf = SQLConf.get
    val generated = conf.wholeStageEnabled ||
      conf.codegenFactoryMode != CodegenObjectFactoryMode.NO_CODEGEN
    val zeroes = generated && expr.getTagValue(AccessSerde.Interpreted).isEmpty &&
      CodeGenerator.isPrimitiveType(expr.valueType)
    accept(MAP_SORT, expr, !expr.keyType.existsRecursively(_.isInstanceOf[MapType]),
      count = if (zeroes) 1 else 0)
  }

  /** Chiều sắp là hằng nên đi qua count. index cho biết mảng có thể chứa null. */
  private def sortArray(expr: SortArray): FunctionSerde.Selected = {
    val ascending = expr.ascendingOrder match {
      case Literal(value: Boolean, BooleanType) => Some(value)
      case _ => None
    }
    val containsNull = expr.base.dataType match {
      case ArrayType(_, nullable) => nullable
      case _ => true
    }
    val comparable = !expr.base.dataType.existsRecursively(_.isInstanceOf[MapType])
    accept(SORT_ARRAY, expr, ascending.isDefined && comparable,
      count = if (ascending.contains(true)) 1 else 0,
      index = if (containsNull) 1 else 0,
      args = Some(Seq(expr.base)))
  }

  /** Codegen tính chuỗi thay null trước mảng và dấu ngăn nên gửi đối số theo thứ tự đó. */
  private def arrayJoin(expr: ArrayJoin): FunctionSerde.Selected =
    accept(ARRAY_JOIN, expr,
      count = expr.nullReplacement.size,
      args = Some(expr.nullReplacement.toSeq ++ Seq(expr.array, expr.delimiter)))

  private def elementType(array: Expression): DataType = array.dataType match {
    case ArrayType(element, _) => element
    case other => other
  }

  private def isArray(dataType: DataType): Boolean = dataType.isInstanceOf[ArrayType]

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean = true,
      count: Int = 0,
      index: Int = 0,
      args: Option[Seq[Expression]] = None): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
        count = count, args = args, index = index, nested = true),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
