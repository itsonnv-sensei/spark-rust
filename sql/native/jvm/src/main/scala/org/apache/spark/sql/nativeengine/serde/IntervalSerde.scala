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
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Chọn hàm Rust cho INTERVAL và TIME, và chặn biểu thức chưa được phép nhận hai nhóm kiểu này. */
private[sql] object IntervalSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Giới hạn để tích của số micro giây hoặc số tháng với DECIMAL vẫn nằm trong 38 chữ số
  private val MaxDayTimeFactorPrecision = 19
  private val MaxYearMonthFactorPrecision = 28

  private val TimeUnits = Set("HOUR", "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND")

  def isInterval(dataType: DataType): Boolean = dataType match {
    case _: YearMonthIntervalType | _: DayTimeIntervalType => true
    case _ => false
  }

  /** Kiểu có chứa INTERVAL ANSI, TIME hoặc VOID, kể cả nằm trong ARRAY, MAP, STRUCT. */
  def hasSpecialType(dataType: DataType): Boolean = dataType match {
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType | NullType => true
    case ArrayType(elementType, _) => hasSpecialType(elementType)
    case MapType(keyType, valueType, _) => hasSpecialType(keyType) || hasSpecialType(valueType)
    case StructType(fields) => fields.exists(f => hasSpecialType(f.dataType))
    case _ => false
  }

  /**
   * Rust thấy INTERVAL và TIME là số nguyên, VOID là BOOLEAN, nên hàm khác có thể sai.
   * Chỉ các biểu thức dưới đây được chạy bằng Rust.
   */
  def permits(expr: Expression): Boolean = {
    val involved =
      hasSpecialType(expr.dataType) || expr.children.exists(c => hasSpecialType(c.dataType))
    !involved || (expr match {
      case _: Attribute | _: Literal | _: Add | _: Subtract | _: UnaryMinus | _: Abs => true
      case _: BinaryComparison | _: In | _: InSet | _: IsNull | _: IsNotNull => true
      case _: Coalesce | _: If | _: CaseWhen | _: Greatest | _: Least => true
      case _: Murmur3Hash | _: CollationAwareMurmur3Hash | _: XxHash64 => true
      // Luôn báo lỗi nên không bao giờ có giá trị kiểu VOID
      case _: RaiseError => true
      // MiscSerde và hàm số nhận riêng hai biểu thức này
      case _: WidthBucket | _: Signum => true
      // Hằng NULL không kiểu được ScalarMoreSerde đổi thành STRING
      case _: JsonArray => true
      // Tạo và lấy phần tử của kiểu lồng nhau không đổi giá trị
      case _: CreateNamedStruct | _: CreateArray | _: GetStructField | _: GetArrayItem => true
      // CsvSerde nhận riêng hai kiểu này
      case _: StructsToCsv => true
      // Bước INTERVAL là hằng và được SequenceSerde tách riêng
      case _: Sequence => true
      case ScalarSubqueryValue(_, _) => true
      case e if TimestampNanosSerde.toFunction(e).isDefined => true
      case e if MiscMoreSerde.toFunction(e).isDefined => true
      case other => toFunction(other).isDefined
    })
  }

  /** CAST chỉ mở rộng khoảng trường của INTERVAL hay độ chính xác của TIME thì giữ nguyên số. */
  def widens(from: DataType, to: DataType): Boolean = (from, to) match {
    case (f: YearMonthIntervalType, t: YearMonthIntervalType) => t.endField >= f.endField
    case (f: DayTimeIntervalType, t: DayTimeIntervalType) => t.endField >= f.endField
    case (f: TimeType, t: TimeType) => t.precision >= f.precision
    case _ => false
  }

  /** None khi biểu thức không thuộc nhóm này hoặc chưa hỗ trợ. */
  def toFunction(expr: Expression): FunctionSerde.Selected =
    intervalFunction(expr)
      .orElse(extractFunction(expr))
      .orElse(timeFunction(expr))
      .orElse(DateTimeSerde.toFunction(expr))
      .orElse(DateTimeMoreSerde.toFunction(expr))
      .orElse(CalendarIntervalSerde.stringToAnsi(expr))

  private def native(
      function: Function,
      mode: proto.EvalMode = proto.EvalMode.ANSI,
      unit: String = "",
      count: Int = 0,
      index: Int = 0,
      args: Option[Seq[Expression]] = None): FunctionSerde.Selected =
    Some(Right(NativeFunction(function, mode, "", unit, 0L, count, args, "", index)))

  // Các biểu thức có nullOnError là bản try, DateTimeSerde nhận
  private def intervalFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: MultiplyYMInterval
        if !e.nullOnError && isFactor(e.right.dataType, MaxYearMonthFactorPrecision) =>
      native(INTERVAL_MULTIPLY)
    case e: MultiplyDTInterval
        if !e.nullOnError && isFactor(e.right.dataType, MaxDayTimeFactorPrecision) =>
      native(INTERVAL_MULTIPLY)
    // Chia cho DECIMAL làm tròn hai lần theo quy tắc riêng nên để Spark
    case e: DivideYMInterval if !e.nullOnError && isFactor(e.right.dataType, 0) =>
      native(INTERVAL_DIVIDE)
    case e: DivideDTInterval if !e.nullOnError && isFactor(e.right.dataType, 0) =>
      native(INTERVAL_DIVIDE)
    case e: TimestampAddInterval
        if !e.nullOnError && e.interval.dataType.isInstanceOf[DayTimeIntervalType] =>
      native(TIMESTAMP_ADD_INTERVAL)
    case e: TimestampAddYMInterval if !e.nullOnError => native(TIMESTAMP_ADD_MONTHS)
    case e: DateAddYMInterval if !e.nullOnError => native(ADD_MONTHS)
    case e: SubtractTimestamps if !e.legacyInterval && !e.nullOnError =>
      native(SUBTRACT_TIMESTAMPS)
    case e: SubtractDates if !e.legacyInterval && !e.nullOnError => native(SUBTRACT_DATES)
    case _: MakeDTInterval => native(MAKE_DT_INTERVAL)
    case _: MakeYMInterval => native(MAKE_YM_INTERVAL)
    case c: Cast if c.dataType.isInstanceOf[StringType] => toText(c.child.dataType)
    case _ => None
  }

  private def toText(from: DataType): FunctionSerde.Selected = from match {
    case t: YearMonthIntervalType =>
      native(INTERVAL_TO_STRING, count = t.startField, index = t.endField)
    case t: DayTimeIntervalType =>
      native(INTERVAL_TO_STRING, count = t.startField, index = t.endField)
    case _: TimeType => native(TIME_TO_STRING)
    case _ => None
  }

  private def isFactor(dataType: DataType, maxPrecision: Int): Boolean = dataType match {
    case _: IntegralType | FloatType | DoubleType => true
    case d: DecimalType => d.precision <= maxPrecision && d.scale >= 0
    case _ => false
  }

  private def extractFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case _: ExtractANSIIntervalYears => native(INTERVAL_EXTRACT, unit = "YEAR")
    case _: ExtractANSIIntervalMonths => native(INTERVAL_EXTRACT, unit = "MONTH")
    case _: ExtractANSIIntervalDays => native(INTERVAL_EXTRACT, unit = "DAY")
    case _: ExtractANSIIntervalHours => native(INTERVAL_EXTRACT, unit = "HOUR")
    case _: ExtractANSIIntervalMinutes => native(INTERVAL_EXTRACT, unit = "MINUTE")
    case _: ExtractANSIIntervalSeconds => native(INTERVAL_EXTRACT, unit = "SECOND")
    case _ => None
  }

  // Hàm TIME tới đây đã được optimizer viết thành StaticInvoke trên DateTimeUtils
  private def timeFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StaticInvoke if e.staticObject == classOf[DateTimeUtils.type] =>
      (e.functionName, e.arguments) match {
        case ("getHoursOfTime", Seq(_)) => native(TIME_FIELD, unit = "HOUR")
        case ("getMinutesOfTime", Seq(_)) => native(TIME_FIELD, unit = "MINUTE")
        case ("getSecondsOfTime", Seq(_)) => native(TIME_FIELD, unit = "SECOND")
        case ("getSecondsOfTimeWithFraction", Seq(time, Literal(precision: Int, _))) =>
          native(TIME_SECOND_FRACTION, count = precision, args = Some(Seq(time)))
        case ("makeTime", Seq(_, _, _)) => native(MAKE_TIME)
        case ("timeAddInterval", Seq(_, _, _, _, _)) => native(TIME_ADD_INTERVAL)
        case ("subtractTimes", Seq(_, _)) => native(SUBTRACT_TIMES)
        case ("timeDiff", Seq(unit, _, _)) if isUnit(unit) => native(TIME_DIFF)
        case ("timeTrunc", Seq(unit, _)) if isUnit(unit) => native(TIME_TRUNC)
        case _ => None
      }
    case _ => None
  }

  /** Đơn vị phải là hằng hợp lệ hoặc null, đơn vị sai thì Spark báo lỗi. */
  private def isUnit(expr: Expression): Boolean = expr match {
    case Literal(null, _: StringType) => true
    case Literal(value: UTF8String, _: StringType) =>
      TimeUnits.contains(value.toString.toUpperCase(Locale.ROOT))
    case _ => false
  }
}
