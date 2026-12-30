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

import com.ibm.icu.lang.UCharacter

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.json.JsonExpressionUtils
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** initcap, instr theo lần khớp, trim_array, XXH3, json_typeof, json_array và IN không hằng. */
private[sql] object ScalarMoreSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Danh sách IN dài hơn thì chuỗi phép so tốn hơn Spark
  private val MaxInItems = 100
  private val MaxComputedInItems = 10

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    // Engine chỉ đổi hoa thường theo ICU có bảng Unicode 17
    case _: InitCap => Some(Either.cond(icuCaseMappings, native(INIT_CAP), fallback(expr)))
    case _: StringInstrWithOccurrence => Some(Right(native(INSTR_OCCURRENCE)))
    case _: TrimArray => Some(Right(native(TRIM_ARRAY).copy(nested = true)))
    case _: Xxh364 => Some(Right(native(XXH3_HASH64)))
    case _: Xxh3128 => Some(Right(native(XXH3_HASH128)))
    case e: StaticInvoke if isJsonTypeof(e) => Some(Right(native(JSON_TYPEOF)))
    case e: JsonArray => Some(jsonArray(e).toRight(fallback(e)))
    case _ => None
  }

  /** IN có phần tử không phải hằng được viết thành chuỗi phép so bằng nối bằng OR. */
  def expandsIn(expr: In): Boolean = {
    val valueType = expr.value.dataType
    // Giá trị được tính lại ở từng phép so nên chỉ nhận danh sách dài khi nó là một cột
    val limit = if (expr.value.isInstanceOf[Attribute]) MaxInItems else MaxComputedInItems
    expr.deterministic && expr.list.nonEmpty && expr.list.length <= limit &&
      !expr.list.forall(_.isInstanceOf[Literal]) &&
      expr.list.forall(item => sameType(item.dataType, valueType))
  }

  // Giá trị null thì không tính danh sách, và OR dừng ở phần tử khớp như Spark
  def expandIn(expr: In): Expression =
    expr.list.map(item => EqualTo(expr.value, item): Expression).reduceLeft(Or(_, _))

  private def native(function: Function): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L)

  private def fallback(expr: Expression): Fallback =
    Fallback(FallbackReason.EXPRESSION, expr.prettyName)

  private def icuCaseMappings: Boolean =
    SQLConf.get.getConf(SQLConf.ICU_CASE_MAPPINGS_ENABLED) &&
      UCharacter.getUnicodeVersion.getMajor == 17

  private def isJsonTypeof(e: StaticInvoke): Boolean = {
    val owner: Class[_] = e.staticObject
    owner == classOf[JsonExpressionUtils] && e.functionName == "jsonTypeof"
  }

  /** Chỉ nhận BOOLEAN, số nguyên và STRING, không có FORMAT JSON. */
  private def jsonArray(expr: JsonArray): Option[NativeFunction] = {
    val keepNulls = expr.nullBehavior == JsonConstructorNullBehavior.Null
    // Hằng NULL không có kiểu bị bỏ, hoặc gửi đi dưới dạng STRING null
    val values: Seq[Expression] = expr.values.flatMap {
      case Literal(null, NullType) =>
        if (keepNulls) Some(Literal(null, StringType)) else None
      case other => Some(other)
    }
    val supported = !expr.formatJson.contains(true) && expr.dataType == StringType &&
      values.forall(v => isJsonScalar(v.dataType))
    if (supported) {
      val count = if (keepNulls) 1 else 0
      Some(native(JSON_ARRAY).copy(count = count, args = Some(values)))
    } else {
      None
    }
  }

  private def isJsonScalar(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case other => other == StringType
  }
}
