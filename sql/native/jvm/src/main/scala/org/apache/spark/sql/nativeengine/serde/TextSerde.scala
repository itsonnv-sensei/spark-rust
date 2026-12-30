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

import java.nio.charset.StandardCharsets
import java.util.Locale

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.json.{JsonPathParser, PathInstruction}
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** JSON, URL, bảng mã và các hàm chuỗi còn lại. */
private[sql] object TextSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  private val Charsets = Set("utf-8", "us-ascii", "iso-8859-1")

  // Số chữ số thập phân nhiều nhất mà engine nhận
  private val MaxPlaces = 340

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: GetJsonObject => jsonObject(e)
    case e: Invoke if e.arguments.isEmpty && e.targetObject.dataType.isInstanceOf[StringType] =>
      e.functionName match {
        case "isValid" => accept(IS_VALID_UTF8, expr)
        case "makeValid" => accept(MAKE_VALID_UTF8, expr)
        case _ => None
      }
    case e: StaticInvoke => staticInvoke(e)
    case e: Elt => accept(ELT, expr, mode = errorMode(e.failOnError))
    case _: Bin => accept(BIN, expr)
    case e: Conv => accept(CONV, expr, mode = errorMode(e.ansiEnabled))
    case e: FormatNumber => formatNumber(e)
    case _ => None
  }

  private def staticInvoke(e: StaticInvoke): FunctionSerde.Selected = {
    val owner: Class[_] = e.staticObject
    if (owner == classOf[ExpressionImplUtils]) {
      e.functionName match {
        case "validateUTF8String" => accept(VALIDATE_UTF8, e)
        case "tryValidateUTF8String" => accept(TRY_VALIDATE_UTF8, e)
        case "quote" => accept(QUOTE, e)
        case "isLuhnNumber" => accept(LUHN_CHECK, e)
        case _ => None
      }
    } else if (owner == UrlCodec.getClass) {
      e.functionName match {
        case "encode" => accept(URL_ENCODE, e)
        case "decode" => accept(URL_DECODE, e, isBooleanLiteral(e.arguments.last))
        case _ => None
      }
    } else if (owner == classOf[Base32] && e.functionName == "encode") {
      accept(BASE32, e)
    } else if (owner == classOf[Encode] && e.functionName == "encode") {
      accept(ENCODE, e, isKnownCharset(e.arguments))
    } else if (owner == classOf[StringDecode] && e.functionName == "decode") {
      accept(DECODE, e, isKnownCharset(e.arguments))
    } else {
      None
    }
  }

  /** Bảng mã phải là hằng engine biết, hai cờ legacy phải là hằng. */
  private def isKnownCharset(arguments: Seq[Expression]): Boolean = arguments match {
    case Seq(_, Literal(name: UTF8String, _), legacyCharsets, errorAction) =>
      Charsets.contains(name.toString.toLowerCase(Locale.ROOT)) &&
        isBooleanLiteral(legacyCharsets) && isBooleanLiteral(errorAction)
    case _ => false
  }

  private def isBooleanLiteral(expr: Expression): Boolean = expr match {
    case Literal(_: Boolean, BooleanType) => true
    case _ => false
  }

  /** Đường dẫn phải là hằng, được phân tích bằng chính bộ phân tích của Spark. */
  private def jsonObject(e: GetJsonObject): FunctionSerde.Selected = {
    val pattern = e.path match {
      // "!" nghĩa là mọi dòng trả null
      case Literal(null, _) => Some("!")
      case Literal(path: UTF8String, _) =>
        Try(JsonPathParser.parse(path.toString)).toOption
          .map(_.map(_.map(encode).mkString).getOrElse("!"))
      case _ => None
    }
    Some(pattern match {
      case Some(encoded) =>
        Right(NativeFunction(GET_JSON_OBJECT, proto.EvalMode.LEGACY, escape = "", unit = "",
          seed = 0L, args = Some(Seq(e.json)), pattern = encoded))
      case None => Left(Fallback(FallbackReason.EXPRESSION, e.prettyName))
    })
  }

  // Các case object của PathInstruction không thấy được từ package này nên so theo tên
  private def encode(instruction: PathInstruction): String = instruction match {
    case PathInstruction.Named(name) =>
      s"N${name.getBytes(StandardCharsets.UTF_8).length}:$name"
    case other =>
      val product = other.asInstanceOf[Product]
      product.productPrefix match {
        case "Index" => s"I${product.productElement(0)};"
        case kind => kind.take(1)
      }
  }

  private def formatNumber(e: FormatNumber): FunctionSerde.Selected = {
    val number = e.x.dataType match {
      case _: IntegralType | _: DecimalType => true
      case _ => false
    }
    val places = e.d match {
      case Literal(value: Int, IntegerType) => value <= MaxPlaces
      case _ => false
    }
    accept(FORMAT_NUMBER, e, number && places)
  }

  private def errorMode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean = true,
      mode: proto.EvalMode = proto.EvalMode.LEGACY): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, mode, escape = "", unit = "", seed = 0L),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
