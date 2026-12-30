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

import java.util.Locale

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Dựng và lấy phần tử của ARRAY, MAP, STRUCT, cùng các hàm trên MAP. */
private[sql] object AccessSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Ký tự có nghĩa riêng trong biểu thức chính quy của Java
  private val RegexSpecial = ".$|()[]{}^?*+\\"

  /** Đánh dấu biểu thức mà Spark tính bằng `eval`, dù toán tử chứa nó có sinh mã. */
  val Interpreted: TreeNodeTag[Unit] = TreeNodeTag[Unit]("nativeEngine.interpreted")

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: CreateArray => accept(CREATE_ARRAY, expr, e.children.nonEmpty)
    // Tên trường là hằng nên chỉ gửi các giá trị, hàm này không bao giờ báo lỗi
    case e: CreateNamedStruct =>
      accept(CREATE_NAMED_STRUCT, expr, e.valExprs.nonEmpty, args = Some(e.valExprs))
    case e: GetStructField =>
      val struct = e.child.dataType.isInstanceOf[StructType]
      accept(GET_STRUCT_FIELD, expr, struct, index = e.ordinal)
    case e: GetArrayStructFields => accept(GET_ARRAY_STRUCT_FIELDS, expr, index = e.ordinal)
    case e: GetArrayItem => accept(GET_ARRAY_ITEM, expr, mode = errorMode(e.failOnError))
    case e: ElementAt => elementAt(e)
    case e: GetMapValue => mapValue(expr, e.child, e.key)
    // Số 1 là spark.sql.legacy.sizeOfNull
    case e: Size => accept(SIZE, expr, count = if (e.legacySizeOfNull) 1 else 0)

    case _: MapKeys => accept(MAP_KEYS, expr)
    case _: MapValues => accept(MAP_VALUES, expr)
    case _: MapEntries => accept(MAP_ENTRIES, expr)
    case e: CreateMap =>
      val interpreted = if (e.getTagValue(Interpreted).isDefined) 1 else 0
      buildMap(CREATE_MAP, expr, e.dataType, e.children.nonEmpty, interpreted)
    case e: MapFromArrays => buildMap(MAP_FROM_ARRAYS, expr, e.dataType)
    case e: MapFromEntries => buildMap(MAP_FROM_ENTRIES, expr, e.dataType)
    case e: MapConcat => buildMap(MAP_CONCAT, expr, e.dataType, e.children.nonEmpty)
    case e: StringToMap =>
      val literals = isPlainText(e.pairDelim) && isPlainText(e.keyValueDelim)
      buildMap(STRING_TO_MAP, expr, e.dataType.asInstanceOf[MapType], literals)
    case _ => None
  }

  private def elementAt(e: ElementAt): FunctionSerde.Selected = e.left.dataType match {
    // Giá trị mặc định khi vượt phạm vi chỉ có ở dạng Spark sinh ra từ hàm khác
    case _: ArrayType =>
      val supported = e.defaultValueOutOfBound.isEmpty && e.right.dataType == IntegerType
      accept(ELEMENT_AT, e, supported, errorMode(e.failOnError))
    case _: MapType => mapValue(e, e.left, e.right)
    case _ => None
  }

  private def mapValue(
      expr: Expression,
      map: Expression,
      key: Expression): FunctionSerde.Selected = {
    val supported = map.dataType match {
      case MapType(keyType, _, _) => sameType(keyType, key.dataType)
      case _ => false
    }
    accept(GET_MAP_VALUE, expr, supported)
  }

  /** Cách xử lý khoá trùng đi theo unit. */
  private def buildMap(
      function: Function,
      expr: Expression,
      dataType: MapType,
      supported: Boolean = true,
      count: Int = 0): FunctionSerde.Selected = {
    val conf = SQLConf.get
    // Engine luôn chuẩn hoá khoá số thực, không theo được cấu hình tắt chuẩn hoá
    val floating = dataType.keyType == FloatType || dataType.keyType == DoubleType
    val normalizes = !floating || !conf.getConf(SQLConf.DISABLE_MAP_KEY_NORMALIZATION)
    val policy = conf.getConf(SQLConf.MAP_KEY_DEDUP_POLICY).toString.toUpperCase(Locale.ROOT)
    accept(function, expr, supported && normalizes, unit = policy, count = count)
  }

  /** Hằng khác rỗng, chỉ gồm ký tự ASCII mà regex của Java hiểu là chữ thường. */
  private def isPlainText(delimiter: Expression): Boolean = delimiter match {
    case Literal(value: UTF8String, _: StringType) =>
      val text = value.toString
      text.nonEmpty && text.forall(c => c < 128 && RegexSpecial.indexOf(c.toInt) < 0)
    case _ => false
  }

  private def errorMode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean = true,
      mode: proto.EvalMode = proto.EvalMode.LEGACY,
      unit: String = "",
      count: Int = 0,
      index: Int = 0,
      args: Option[Seq[Expression]] = None): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, mode, escape = "", unit = unit, seed = 0L,
        count = count, args = args, index = index, nested = true),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
