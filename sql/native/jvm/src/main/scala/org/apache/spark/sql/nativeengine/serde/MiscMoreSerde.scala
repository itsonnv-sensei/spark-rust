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

import java.text.{DecimalFormat, DecimalFormatSymbols}
import java.util.Locale

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.expressions.url.ParseUrlEvaluator
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Chọn hàm Rust cho parse_url, time_bucket, hàm băm, mã hoá và định dạng theo mẫu. */
private[sql] object MiscMoreSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Phần mẫu DecimalFormat mà engine làm được: nhóm, số 0 bắt buộc và phần lẻ
  private val SimplePattern = "[#,]*0*(\\.0*#*)?"

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: Invoke if e.functionName == "evaluate" && isParseUrl(e.targetObject) =>
      // Đối tượng đích không phải dữ liệu nên chỉ gửi các đối số
      Some(Right(native(PARSE_URL, args = Some(e.arguments))))
    case e: TimeBucket => Some(timeBucket(e))
    case _: FarmFingerprint => Some(Right(native(FARM_FINGERPRINT)))
    case e: StaticInvoke => invoked(e)
    case e: FormatNumber if e.d.dataType.isInstanceOf[StringType] => Some(formatNumber(e))
    case _ => None
  }

  /** Nút Rust tự mang quy tắc múi giờ nên múi giờ đó được phép khác múi giờ phiên. */
  def carriesZone(expr: Expression): Boolean = expr match {
    case e: StaticInvoke if e.staticObject == classOf[DateTimeUtils.type] =>
      zonedDateTime(e).isDefined
    case _ => false
  }

  private def native(
      function: Function,
      args: Option[Seq[Expression]] = None,
      pattern: String = "",
      zones: Seq[proto.TimeZoneRules] = Nil): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
      args = args, pattern = pattern, zones = zones)

  private def fallback(expr: Expression): Fallback =
    Fallback(FallbackReason.EXPRESSION, expr.prettyName)

  private def isParseUrl(target: Expression): Boolean = target match {
    case Literal(_: ParseUrlEvaluator, _) => true
    case _ => false
  }

  private def timeBucket(e: TimeBucket): Either[Fallback, NativeFunction] =
    e.children(1).dataType match {
      case TimestampNTZType => Right(native(TIME_BUCKET))
      case TimestampType =>
        e.timeZoneId.flatMap(id => Try(TimeZoneSerde.rules(id)).toOption)
          .map(rules => native(TIME_BUCKET, zones = Seq(rules)))
          .toRight(fallback(e))
      case _ => Left(fallback(e))
    }

  private def invoked(e: StaticInvoke): FunctionSerde.Selected = {
    val name = e.functionName
    if (e.staticObject == classOf[UnBase32] && name == "decode") {
      Some(Right(native(FROM_BASE32)))
    } else if (e.staticObject == classOf[ExpressionImplUtils]) {
      name match {
        case "hmac" => Some(Right(native(HMAC)))
        case "aesDecrypt" => Some(Right(native(AES_DECRYPT)))
        case "tryAesDecrypt" => Some(Right(native(TRY_AES_DECRYPT)))
        case "aesEncrypt" =>
          Some(Either.cond(!randomIv(e.arguments), native(AES_ENCRYPT), fallback(e)))
        case _ => None
      }
    } else if (e.staticObject == classOf[DateTimeUtils.type]) {
      zonedDateTime(e)
    } else {
      None
    }
  }

  /** IV hằng để trống ở chế độ khác ECB thì Spark sinh ngẫu nhiên. */
  private def randomIv(arguments: Seq[Expression]): Boolean = arguments match {
    case Seq(_, _, mode, _, iv, _) =>
      val empty = iv match {
        case Literal(value: Array[Byte], _) => value.isEmpty
        case Literal(value: UTF8String, _) => value.numBytes == 0
        case Cast(Literal(value: UTF8String, _), _, _, _) => value.numBytes == 0
        case _ => false
      }
      val ecb = mode match {
        case Literal(value: UTF8String, _) => value.toString.equalsIgnoreCase("ECB")
        case _ => false
      }
      empty && !ecb
    case _ => false
  }

  /** make_timestamp(date, time, tz) với múi giờ hằng khác múi giờ phiên. */
  private def zonedDateTime(e: StaticInvoke): FunctionSerde.Selected =
    (e.functionName, e.arguments) match {
      case ("makeTimestamp", Seq(date, time, Literal(zone: UTF8String, _: StringType)))
          if date.dataType == DateType && time.dataType.isInstanceOf[TimeType] &&
            e.dataType == TimestampType &&
            zone.toString != SQLConf.get.sessionLocalTimeZone =>
        // Múi giờ sai thì để Spark báo lỗi
        Try(TimeZoneSerde.rules(zone.toString)).toOption
          .map(rules => Right(native(MAKE_TIMESTAMP_DATE_TIME_ZONED, zones = Seq(rules))))
      case _ => None
    }

  private def formatNumber(e: FormatNumber): Either[Fallback, NativeFunction] = {
    val numeric = e.x.dataType match {
      case _: IntegralType => true
      case d: DecimalType => d.scale >= 0
      case _ => false
    }
    val pattern = e.d match {
      case Literal(value: UTF8String, _) if numeric => javaPattern(value.toString)
      case _ => None
    }
    pattern.map(p => native(FORMAT_NUMBER_PATTERN, pattern = p)).toRight(fallback(e))
  }

  /** Đọc mẫu bằng chính DecimalFormat rồi gửi bốn số cho Rust. */
  private def javaPattern(pattern: String): Option[String] = {
    val simple = pattern.matches(SimplePattern) && pattern.exists(c => c == '#' || c == '0')
    if (!simple) {
      None
    } else {
      Try {
        val format = new DecimalFormat("", new DecimalFormatSymbols(Locale.US))
        format.applyLocalizedPattern(pattern)
        format
      }.toOption.filter { f =>
        // Phần lẻ bắt buộc thì dấu chấm luôn hiện, cờ này không còn ý nghĩa
        (!f.isDecimalSeparatorAlwaysShown || f.getMinimumFractionDigits > 0) &&
          f.getMinimumIntegerDigits <= 38 && f.getMaximumFractionDigits <= 340
      }.map { f =>
        val group = if (f.isGroupingUsed) f.getGroupingSize else 0
        Seq(f.getMinimumIntegerDigits, f.getMinimumFractionDigits,
          f.getMaximumFractionDigits, group).mkString(",")
      }
    }
  }
}
