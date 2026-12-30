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
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Đọc và viết thời gian theo định dạng hằng. Tập mẫu nhận phải khớp `time_format.rs`. */
private[sql] object TimeFormatSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  private val Separators = "-.:/ _,"

  // Số lớp ngoặc vuông lồng nhau tối đa, bằng MAX_DEPTH bên Rust
  private val MaxDepth = 4

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: GetTimestamp => getTimestamp(e)
    case e: ToUnixTimestamp => toUnixTimestamp(e, e.timeExp, e.format, e.failOnError)
    case e: UnixTimestamp => toUnixTimestamp(e, e.timeExp, e.format, e.failOnError)
    case e: FromUnixTime =>
      val supported = e.sec.dataType == LongType && isDisplayFormat(e.format, timeOnly = false)
      accept(FROM_UNIXTIME, e, supported, proto.EvalMode.LEGACY, unit = zoneName(e.timeZoneId))
    case _ => None
  }

  /** `date_format` và `to_char` trên TIMESTAMP hoặc TIME. */
  def dateFormat(expr: DateFormatClass): FunctionSerde.Selected = expr.left.dataType match {
    case TimestampType =>
      val supported = isDisplayFormat(expr.right, timeOnly = false)
      accept(FORMAT_TIMESTAMP, expr, supported, proto.EvalMode.LEGACY,
        unit = zoneName(expr.timeZoneId))
    case _: TimeType =>
      val supported = isDisplayFormat(expr.right, timeOnly = true)
      accept(FORMAT_TIME, expr, supported, proto.EvalMode.LEGACY)
    case _ => accept(FORMAT_TIMESTAMP, expr, supported = false, proto.EvalMode.LEGACY)
  }

  /** Múi giờ mà engine cần để tính riêng biểu thức này, None nếu kết quả không phụ thuộc. */
  def zoneId(expr: Expression): Option[String] = expr match {
    case e: GetTimestamp
        if e.dataType == TimestampType || e.dataType.isInstanceOf[TimestampLTZNanosType] =>
      e.timeZoneId
    case e: ToUnixTimestamp if readsZone(e.timeExp) => e.timeZoneId
    case e: UnixTimestamp if readsZone(e.timeExp) => e.timeZoneId
    case e: FromUnixTime => e.timeZoneId
    case _ => None
  }

  // TIMESTAMP và TIMESTAMP_NTZ chỉ chia cho một triệu nên không cần múi giờ
  private def readsZone(input: Expression): Boolean =
    isString(input.dataType) || input.dataType == DateType

  private def getTimestamp(expr: GetTimestamp): FunctionSerde.Selected = {
    // Họ và số chữ số lẻ của kết quả nano giây, họ rỗng là kiểu micro giây
    val (family, precision) = expr.dataType match {
      case TimestampType | TimestampNTZType => ("", Some(0))
      case t: TimestampLTZNanosType => ("LTZ", Some(t.precision))
      case t: TimestampNTZNanosType => ("NTZ", Some(t.precision))
      case _ => ("", None)
    }
    val supported = isString(expr.left.dataType) && precision.isDefined &&
      isInputFormat(expr.right)
    accept(PARSE_TIMESTAMP, expr, supported, errorMode(expr.failOnError), unit = family,
      count = retryFlag(expr.failOnError), index = precision.getOrElse(0),
      nested = family.nonEmpty)
  }

  private def toUnixTimestamp(
      expr: Expression,
      input: Expression,
      format: Expression,
      failOnError: Boolean): FunctionSerde.Selected = {
    val supported = input.dataType match {
      case _: StringType => isInputFormat(format)
      // Spark không tính định dạng, engine chỉ cần nó là hằng
      case DateType | TimestampType | TimestampNTZType => format.isInstanceOf[Literal]
      case _ => false
    }
    accept(TO_UNIX_TIMESTAMP, expr, supported, errorMode(failOnError),
      count = retryFlag(failOnError))
  }

  // Khác CORRECTED mà không báo lỗi thì dòng hỏng phải để JVM thử bộ đọc cũ
  private def retryFlag(failOnError: Boolean): Int = {
    val policy = SQLConf.get.legacyTimeParserPolicy
    if (!failOnError && policy != LegacyBehaviorPolicy.CORRECTED) 1 else 0
  }

  /** LEGACY dùng bộ đọc và viết cũ nên biểu thức phải để Spark tính. */
  def needsSpark(expr: Expression, policy: LegacyBehaviorPolicy.Value): Boolean =
    policy == LegacyBehaviorPolicy.LEGACY && (expr match {
      case e: GetTimestamp => isString(e.left.dataType)
      case e: ToUnixTimestamp => isString(e.timeExp.dataType)
      case e: UnixTimestamp => isString(e.timeExp.dataType)
      case _: FromUnixTime => true
      case _ => false
    })

  private def isInputFormat(format: Expression): Boolean = format match {
    case Literal(value: UTF8String, _: StringType) => isInputPattern(value.toString)
    case _ => false
  }

  // date_format và from_unixtime, riêng TIMESTAMP thêm được chữ múi giờ và ngoặc vuông
  private def isDisplayFormat(format: Expression, timeOnly: Boolean): Boolean = format match {
    case Literal(value: UTF8String, _: StringType) =>
      value.isValid && isWritePattern(value.toString, timeOnly, zoned = !timeOnly)
    case _ => false
  }

  // Tên mà chữ VV in ra, giống zoneId.getId của Spark
  private def zoneName(timeZoneId: Option[String]): String =
    timeZoneId.map(DateTimeUtils.getZoneId(_).getId).getOrElse("")

  private def runLength(pattern: String, at: Int): Int =
    pattern.indexWhere(_ != pattern.charAt(at), at) match {
      case -1 => pattern.length - at
      case end => end - at
    }

  private def plainLiteral(c: Char): Boolean = c >= ' ' && c <= '~' && "iIkKsS'".indexOf(c) < 0

  private[serde] def isInputPattern(pattern: String): Boolean = inputGroups(pattern).isDefined

  /** Mẫu đọc TIME chỉ gồm HH, mm, ss, ký tự ngăn cách, chữ trong nháy và phần lẻ ở cuối. */
  def isTimeInputPattern(pattern: String): Boolean =
    isInputPattern(pattern) && pattern.replaceAll("'[^']*'", "/")
      .matches("(HH|mm|ss|[-.:/ _,])*(ss\\.S{1,9})?")

  // Mỗi nhóm trường chỉ xuất hiện một lần, bốn loại giờ chung nhóm H, độ lệch là nhóm X
  private def inputGroup(letter: Char, count: Int): Option[Char] = letter match {
    case 'y' if count <= 6 => Some('y')
    case 'M' if count <= 4 => Some('M')
    case 'd' | 'm' | 's' if count <= 2 => Some(letter)
    case 'H' | 'k' | 'h' | 'K' if count <= 2 => Some('H')
    case 'a' if count == 1 => Some('a')
    case 'S' if count <= 9 => Some('S')
    case 'X' if count <= 5 => Some('X')
    case 'Z' if count <= 3 || count == 5 => Some('X')
    case _ => None
  }

  private def isNumberField(letter: Char, count: Int): Boolean =
    "ydHkhKms".indexOf(letter.toInt) >= 0 || (letter == 'M' && count <= 2)

  /** Các nhóm trường của mẫu đọc, theo đúng điều kiện của `Pattern::new` bên Rust. */
  private def inputGroups(pattern: String): Option[Set[Char]] = {
    var seen = Set.empty[Char]
    var halfHour = false
    var afterNumber = false
    var depth = 0
    var at = 0
    var valid = true
    while (valid && at < pattern.length) {
      val first = pattern.charAt(at)
      if (first == '\'') {
        val end = pattern.indexOf('\'', at + 1)
        valid = end > at + 1 && !pattern.startsWith("'", end + 1) &&
          pattern.substring(at + 1, end).forall(plainLiteral)
        afterNumber = false
        at = end + 1
      } else if (first == '[' || first == ']') {
        depth += (if (first == '[') 1 else -1)
        valid = depth >= 0 && depth <= MaxDepth
        afterNumber = false
        at += 1
      } else if (Separators.indexOf(first.toInt) >= 0) {
        afterNumber = false
        at += 1
      } else {
        val length = runLength(pattern, at)
        val group = inputGroup(first, length)
        // Một chữ S ngay sau trường số sẽ nhập vào trường đó
        valid = group.exists(g => !seen.contains(g)) &&
          !(first == 'S' && length == 1 && afterNumber)
        seen ++= group
        halfHour ||= first == 'h' || first == 'K'
        afterNumber = isNumberField(first, length)
        at += length
      }
    }
    // Chỉ có múi giờ, hoặc AM, PM không đi cùng giờ 12 thì để Spark
    Option.when(valid && (seen - 'X').nonEmpty && (!seen('a') || halfHour))(seen)
  }

  /** Vị trí sau đoạn nháy đơn mở tại `at`, -1 khi thiếu nháy đóng. */
  private def quoteEnd(pattern: String, at: Int): Int = {
    var next = at + 1
    while (next < pattern.length) {
      if (pattern.charAt(next) != '\'') {
        next += 1
      } else if (pattern.startsWith("'", next + 1)) {
        next += 2
      } else {
        return next + 1
      }
    }
    -1
  }

  private def isLetter(c: Char): Boolean = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')

  private def isOutputField(letter: Char, count: Int, timeOnly: Boolean): Boolean = letter match {
    case 'H' | 'k' | 'h' | 'K' | 'm' | 's' => count <= 2
    case 'S' => count <= 9
    case 'a' => count == 1
    case 'y' => !timeOnly && count <= 6
    case 'M' | 'E' | 'Q' => !timeOnly && count <= 4
    case 'd' | 'L' | 'q' => !timeOnly && count <= 2
    case 'D' => !timeOnly && count <= 3
    case _ => false
  }

  private def isZoneField(letter: Char, count: Int): Boolean = letter match {
    case 'X' | 'x' | 'Z' => count <= 5
    case 'O' => count == 1 || count == 4
    case 'V' => count == 2
    case _ => false
  }

  /** Mẫu viết của CSV và JSON, không nhận chữ múi giờ và ngoặc vuông. */
  private[serde] def isOutputPattern(pattern: String, timeOnly: Boolean): Boolean =
    isWritePattern(pattern, timeOnly, zoned = false)

  /** Mẫu viết: các trường được lặp, ký tự không phải chữ cái được chép nguyên. */
  private def isWritePattern(pattern: String, timeOnly: Boolean, zoned: Boolean): Boolean = {
    var at = 0
    var depth = 0
    // Mẫu chỉ toàn ngoặc vuông không viết ra gì nên để Spark
    var valid = pattern.exists(c => c != '[' && c != ']')
    while (valid && at < pattern.length) {
      val first = pattern.charAt(at)
      if (first == '\'') {
        at = quoteEnd(pattern, at)
        valid = at > 0
      } else if (isLetter(first)) {
        val length = runLength(pattern, at)
        valid = isOutputField(first, length, timeOnly) || (zoned && isZoneField(first, length))
        at += length
      } else if (zoned && (first == '[' || first == ']')) {
        depth += (if (first == '[') 1 else -1)
        valid = depth >= 0
        at += 1
      } else {
        valid = "[]{}#".indexOf(first.toInt) < 0
        at += 1
      }
    }
    valid
  }

  private def isString(dataType: DataType): Boolean = dataType.isInstanceOf[StringType]

  private def errorMode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean,
      mode: proto.EvalMode,
      unit: String = "",
      count: Int = 0,
      index: Int = 0,
      nested: Boolean = false): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, mode, escape = "", unit = unit, seed = 0L, count = count,
        index = index, nested = nested),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
