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

import scala.jdk.CollectionConverters._
import scala.util.Try

import com.ibm.icu.lang.UCharacter

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.catalyst.util.{DateTimeUtils, StringUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Một hàm Rust nhận được, đối số là children của biểu thức Spark. Chỉ được đặt `args` khi hàm
 * không thể báo lỗi.
 */
private[sql] case class NativeFunction(
    function: proto.ScalarFunction.Function,
    mode: proto.EvalMode,
    escape: String,
    unit: String,
    seed: Long,
    count: Int = 0,
    args: Option[Seq[Expression]] = None,
    pattern: String = "",
    index: Int = 0,
    nested: Boolean = false,
    zones: Seq[proto.TimeZoneRules] = Nil) {

  def toProto(args: Seq[proto.Expression]): proto.ScalarFunction.Builder =
    proto.ScalarFunction.newBuilder()
      .setFunction(function)
      .setMode(mode)
      .addAllArgs(args.asJava)
      .setEscape(escape)
      .setUnit(unit)
      .setSeed(seed)
      .setCount(count)
      .setPattern(pattern)
      .setIndex(index)
      .addAllZones(zones.asJava)
}

/** Chọn hàm Rust cho biểu thức Spark. Kiểu và collation của con do ExpressionSerde kiểm tra. */
private[sql] object FunctionSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  type Selected = Option[Either[Fallback, NativeFunction]]

  private val ShaBitLengths = Set(0, 224, 256, 384, 512)

  // Đơn vị chung của TIMESTAMP_ADD và TIMESTAMP_DIFF, riêng ADD có thêm DAYOFYEAR
  private val TimeUnits = Set("MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR", "DAY",
    "WEEK", "MONTH", "QUARTER", "YEAR")


  /** None khi biểu thức không thuộc nhóm hàm. */
  def toFunction(expr: Expression): Selected =
    // Các nhóm này dùng chung lớp biểu thức với nhóm sau nên phải đứng trước
    NormalizeSerde.toFunction(expr)
      .orElse(CollationMoreSerde.toFunction(expr))
      .orElse(CollationSerde.toFunction(expr))
      .orElse(TimestampNanosSerde.toFunction(expr))
      .orElse(MiscMoreSerde.toFunction(expr))
      .orElse(VariantMoreSerde.toFunction(expr))
      .orElse(VariantSerde.toFunction(expr))
      .orElse(VariantGetSerde.toFunction(expr))
      .orElse(CharVarcharSerde.toFunction(expr))
      .orElse(IntervalSerde.toFunction(expr))
      .orElse(ArraySerde.toFunction(expr))
      .orElse(SequenceSerde.toFunction(expr))
      .orElse(CalendarIntervalSerde.toFunction(expr))
      .orElse(ScalarExtraSerde.toFunction(expr))
      .orElse(stringFunction(expr))
      .orElse(moreStringFunction(expr))
      .orElse(mathFunction(expr))
      .orElse(dateFunction(expr))
      .orElse(timeFunction(expr))
      .orElse(MiscSerde.toFunction(expr))
      .orElse(TimeFormatSerde.toFunction(expr))
      .orElse(RegexSerde.toFunction(expr))
      .orElse(FromJsonSerde.toFunction(expr))
      .orElse(FromCsvSerde.toFunction(expr))
      .orElse(SqlJsonSerde.toFunction(expr))
      .orElse(JsonSerde.toFunction(expr))
      .orElse(XmlSerde.toFunction(expr))
      .orElse(CsvSerde.toFunction(expr))
      .orElse(TextSerde.toFunction(expr))
      .orElse(CalendarSerde.toFunction(expr))
      .orElse(PositionSerde.toFunction(expr))
      .orElse(MathSerde.toFunction(expr))
      .orElse(TextMoreSerde.toFunction(expr))
      .orElse(NumberFormatSerde.toFunction(expr))
      .orElse(TextExtraSerde.toFunction(expr))
      .orElse(NestedCastSerde.toFunction(expr))
      .orElse(ScalarMoreSerde.toFunction(expr))
      // Đứng cuối để split(...)[i] và size(regexp_extract_all) đi đường riêng đã có
      .orElse(AccessSerde.toFunction(expr))

  /** Số byte mỗi dòng của hàm làm chuỗi dài ra theo một hằng số, dùng để chia batch. */
  def resultBytes(expr: Expression): Option[Long] = expr match {
    case StringLPad(_, Literal(length: Int, _), _) => Some(math.max(0L, length))
    case StringRPad(_, Literal(length: Int, _), _) => Some(math.max(0L, length))
    case StringRepeat(_, Literal(times: Int, _)) =>
      Some(math.max(0L, times) * StringType.defaultSize)
    case StringSpace(Literal(length: Int, _)) => Some(math.max(0L, length))
    case _ => ScalarExtraSerde.resultBytes(expr)
  }

  private def stringFunction(expr: Expression): Selected = expr match {
    // Độ dài của BINARY là số byte
    case e: Length =>
      accept(if (isString(e.child.dataType)) LENGTH else OCTET_LENGTH, expr)
    case _: OctetLength => accept(OCTET_LENGTH, expr)
    // Engine chỉ đổi hoa thường theo ICU có bảng Unicode 17
    case _: Upper => accept(UPPER, expr, icuCaseMappings)
    case _: Lower => accept(LOWER, expr, icuCaseMappings)
    case _: StringTrim => accept(TRIM, expr)
    case _: StringTrimLeft => accept(LTRIM, expr)
    case _: StringTrimRight => accept(RTRIM, expr)
    case e: Substring => accept(SUBSTRING, expr, isString(e.str.dataType))
    case e: Concat =>
      val supported = (isString(e.dataType) || e.dataType == BinaryType) &&
        e.children.nonEmpty && e.children.forall(c => sameType(c.dataType, e.dataType))
      accept(CONCAT, expr, supported)
    case _: ConcatWs => accept(CONCAT_WS, expr)
    case e: Like =>
      val supported = !e.escapeChar.isSurrogate && isValidPattern(e.right, e.escapeChar)
      accept(LIKE, expr, supported, escape = e.escapeChar.toString)
    case _: Contains => accept(CONTAINS, expr)
    case _: StartsWith => accept(STARTS_WITH, expr)
    case _: EndsWith => accept(ENDS_WITH, expr)
    case _: StringReplace => accept(REPLACE, expr)
    case _: StringLPad => accept(LPAD, expr)
    case _: StringRPad => accept(RPAD, expr)
    case _: StringInstr => accept(INSTR, expr)
    case _: StringLocate => accept(LOCATE, expr)
    case _: StringRepeat => accept(REPEAT, expr)
    case e: Reverse => accept(REVERSE, expr, isString(e.child.dataType))
    case _: Ascii => accept(ASCII, expr)
    case _ => None
  }

  private def mathFunction(expr: Expression): Selected = expr match {
    case e: Round =>
      accept(ROUND, expr, isValidScale(e.child, e.scale), errorMode(e.ansiEnabled))
    case e: BRound =>
      accept(BROUND, expr, isValidScale(e.child, e.scale), errorMode(e.ansiEnabled))
    case e: RoundCeil => accept(ROUND_CEIL, expr, isValidScale(e.child, e.scale))
    case e: RoundFloor => accept(ROUND_FLOOR, expr, isValidScale(e.child, e.scale))
    case e: Ceil => accept(CEIL, expr, mode = errorMode(e.failOnError))
    case e: Floor => accept(FLOOR, expr, mode = errorMode(e.failOnError))
    case _: Sqrt => accept(SQRT, expr)
    case _: Signum => accept(SIGNUM, expr)
    case e: Greatest =>
      accept(GREATEST, expr, isComparable(e.dataType, e.children),
        nested = TypeSerde.isNested(e.dataType))
    case e: Least =>
      accept(LEAST, expr, isComparable(e.dataType, e.children),
        nested = TypeSerde.isNested(e.dataType))
    case _: IsNaN => accept(IS_NAN, expr)
    case _: NaNvl => accept(NANVL, expr, sameTypes(expr.children))
    case _: BitwiseAnd => accept(BIT_AND, expr, sameTypes(expr.children))
    case _: BitwiseOr => accept(BIT_OR, expr, sameTypes(expr.children))
    case _: BitwiseXor => accept(BIT_XOR, expr, sameTypes(expr.children))
    case _: BitwiseNot => accept(BIT_NOT, expr)
    case _: ShiftLeft => accept(SHIFT_LEFT, expr)
    case _: ShiftRight => accept(SHIFT_RIGHT, expr)
    case _: ShiftRightUnsigned => accept(SHIFT_RIGHT_UNSIGNED, expr)
    case _ => None
  }

  private def dateFunction(expr: Expression): Selected = expr match {
    case _: Year => accept(YEAR, expr)
    case _: Quarter => accept(QUARTER, expr)
    case _: Month => accept(MONTH, expr)
    case _: DayOfMonth => accept(DAY_OF_MONTH, expr)
    case _: DayOfWeek => accept(DAY_OF_WEEK, expr)
    case _: WeekDay => accept(WEEK_DAY, expr)
    case _: DayOfYear => accept(DAY_OF_YEAR, expr)
    case _: WeekOfYear => accept(WEEK_OF_YEAR, expr)
    // Các hàm dưới đây báo lỗi khi kết quả vượt miền DATE, kể cả khi tắt ANSI
    case _: LastDay => accept(LAST_DAY, expr, mode = proto.EvalMode.ANSI)
    case e: DateAdd => dateArithmetic(DATE_ADD, expr, e.nullOnError)
    case e: DateSub => dateArithmetic(DATE_SUB, expr, e.nullOnError)
    case _: DateDiff => accept(DATE_DIFF, expr, mode = proto.EvalMode.ANSI)
    case _: AddMonths => accept(ADD_MONTHS, expr, mode = proto.EvalMode.ANSI)
    case e: TruncDate =>
      accept(TRUNC_DATE, expr, isValidTrunc(e.date, e.format), proto.EvalMode.ANSI)
    case e: MakeDate => accept(MAKE_DATE, expr, mode = errorMode(e.failOnError))
    case e: NextDay => accept(NEXT_DAY, expr, mode = errorMode(e.failOnError))
    case _ => None
  }

  private def moreStringFunction(expr: Expression): Selected = expr match {
    case _: SubstringIndex => accept(SUBSTRING_INDEX, expr)
    case _: StringTranslate => accept(TRANSLATE, expr)
    case _: BitLength => accept(BIT_LENGTH, expr)
    case _: Hex => accept(HEX, expr)
    case e: Unhex => accept(UNHEX, expr, mode = errorMode(e.failOnError))
    // base64 tới engine dưới dạng StaticInvoke, đối số thứ hai là hằng chunkBase64
    case e: StaticInvoke if e.staticObject == classOf[Base64] && e.functionName == "encode" =>
      accept(BASE64, expr)
    // Bản try_to_binary trả null khi chuỗi sai
    case e: UnBase64 =>
      val mode = if (e.nullOnInvalidInput) proto.EvalMode.TRY else errorMode(e.failOnError)
      accept(UNBASE64, expr, mode = mode)
    case _: Md5 => accept(MD5, expr)
    case _: Sha1 => accept(SHA1, expr)
    case e: Sha2 => accept(SHA2, expr, isValidBitLength(e.right))
    case _: Crc32 => accept(CRC32, expr)
    case _: Levenshtein => accept(LEVENSHTEIN, expr)
    case _: Chr => accept(CHR, expr)
    // Engine đếm theo ký tự, còn BINARY đếm theo byte
    case e: Overlay => accept(OVERLAY, expr, isString(e.dataType))
    case _: SoundEx => accept(SOUNDEX, expr)
    case _: FindInSet => accept(FIND_IN_SET, expr)
    case _: StringSpace => accept(STRING_SPACE, expr)
    case e: Murmur3Hash => accept(MURMUR3_HASH, expr, seed = e.seed, nested = true)
    // Collation khác nhị phân đã bị từ chối khi đổi kiểu, nên hai hàm băm như nhau
    case e: CollationAwareMurmur3Hash =>
      accept(MURMUR3_HASH, expr, seed = e.seed, nested = true)
    case e: XxHash64 => accept(XXHASH64, expr, seed = e.seed, nested = true)
    case _ => None
  }

  private def timeFunction(expr: Expression): Selected = expr match {
    case _: Hour => accept(HOUR, expr)
    case _: Minute => accept(MINUTE, expr)
    case _: Second => accept(SECOND, expr)
    case _: SecondWithFraction => accept(SECOND_WITH_FRACTION, expr)
    case e: TruncTimestamp =>
      val supported = isValidTrunc(
        e.timestamp, e.format, DateTimeUtils.MIN_LEVEL_OF_TIMESTAMP_TRUNC)
      accept(TRUNC_TIMESTAMP, expr, supported, proto.EvalMode.ANSI)
    case _: UnixSeconds => accept(UNIX_SECONDS, expr)
    case _: UnixMillis => accept(UNIX_MILLIS, expr)
    case _: UnixMicros => accept(UNIX_MICROS, expr)
    // Số thực và DECIMAL có cách làm tròn và báo lỗi riêng, để Spark chạy
    case e: SecondsToTimestamp =>
      accept(SECONDS_TO_TIMESTAMP, expr, isIntegral(e.child.dataType), proto.EvalMode.ANSI)
    case _: MillisToTimestamp => accept(MILLIS_TO_TIMESTAMP, expr, mode = proto.EvalMode.ANSI)
    case _: MicrosToTimestamp => accept(MICROS_TO_TIMESTAMP, expr)
    case _: UnixDate => accept(UNIX_DATE, expr)
    case _: DateFromUnixDate => accept(DATE_FROM_UNIX_DATE, expr)
    case e: TimestampAdd =>
      val unit = e.unit.toUpperCase(Locale.ROOT)
      val supported = TimeUnits.contains(unit) || unit == "DAYOFYEAR"
      accept(TIMESTAMP_ADD, expr, supported, proto.EvalMode.ANSI, unit = unit)
    case e: TimestampDiff =>
      val unit = e.unit.toUpperCase(Locale.ROOT)
      accept(TIMESTAMP_DIFF, expr, TimeUnits.contains(unit), proto.EvalMode.ANSI, unit = unit)
    case e: MonthsBetween => accept(MONTHS_BETWEEN, expr, isBooleanLiteral(e.roundOff))
    case _ => None
  }

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean = true,
      mode: proto.EvalMode = proto.EvalMode.LEGACY,
      escape: String = "",
      reason: FallbackReason.Value = FallbackReason.EXPRESSION,
      unit: String = "",
      seed: Long = 0L,
      nested: Boolean = false): Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, mode, escape, unit, seed, nested = nested),
      Fallback(reason, expr.prettyName)))

  /** Bản try trả null khi tràn, engine chưa hỗ trợ. */
  private def dateArithmetic(function: Function, expr: Expression, nullOnError: Boolean): Selected =
    accept(function, expr, !nullOnError, proto.EvalMode.ANSI, reason = FallbackReason.EVAL_MODE)

  private def errorMode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY

  private def icuCaseMappings: Boolean =
    SQLConf.get.getConf(SQLConf.ICU_CASE_MAPPINGS_ENABLED) &&
      UCharacter.getUnicodeVersion.getMajor == 17

  private def isString(dataType: DataType): Boolean = dataType.isInstanceOf[StringType]

  private def sameTypes(exprs: Seq[Expression]): Boolean =
    exprs.forall(e => sameType(e.dataType, exprs.head.dataType))

  /** Kiểu mà GREATEST và LEAST của engine so sánh được. */
  private def isComparable(dataType: DataType, children: Seq[Expression]): Boolean = {
    val supported = dataType match {
      case _: IntegralType | FloatType | DoubleType | _: DecimalType => true
      case BooleanType | BinaryType | DateType | TimestampType | TimestampNTZType => true
      case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
      case _: ArrayType | _: StructType => RowOrdering.isOrderable(dataType)
      case other => isString(other)
    }
    supported && children.forall(c => sameType(c.dataType, dataType))
  }

  /** Mẫu phải là hằng và đúng cú pháp, vì Spark có thể báo lỗi mẫu sai cả khi không có dòng. */
  private def isValidPattern(pattern: Expression, escapeChar: Char): Boolean = pattern match {
    case Literal(value: UTF8String, _) =>
      value.isValid && Try(StringUtils.escapeLikeRegex(value.toString, escapeChar)).isSuccess
    case _ => false
  }

  /** Số chữ số làm tròn phải là hằng khác null. */
  private def isValidScale(child: Expression, scale: Expression): Boolean = scale match {
    case Literal(digits: Int, IntegerType) =>
      child.dataType match {
        // Kết quả cần hơn 38 chữ số thì Spark có thể lỗi ngay cả khi tắt ANSI
        case DecimalType.Fixed(precision, s) if digits < 0 =>
          math.max(precision - s + 1L, 1L - digits) <= DecimalType.MAX_PRECISION
        // Ngoài khoảng này chữ số của số thực trong Java và Rust có thể khác nhau
        case FloatType | DoubleType => digits >= -400 && digits <= 300
        case _ => digits >= -400
      }
    case _ => false
  }

  /** Định dạng phải là hằng. Định dạng sai thì Spark không tính đến giá trị cần cắt. */
  private def isValidTrunc(
      value: Expression,
      format: Expression,
      minLevel: Int = DateTimeUtils.MIN_LEVEL_OF_DATE_TRUNC): Boolean = format match {
    case Literal(text: UTF8String, _) =>
      DateTimeUtils.parseTruncLevel(text) >= minLevel ||
        ExprUtils.canEvaluateUnconditionally(value)
    case _ => false
  }

  /** Độ dài khác các số này thì Spark trả null, engine chưa hỗ trợ. */
  private def isValidBitLength(bits: Expression): Boolean = bits match {
    case Literal(value: Int, IntegerType) => ShaBitLengths.contains(value)
    case _ => false
  }

  private def isIntegral(dataType: DataType): Boolean = dataType.isInstanceOf[IntegralType]

  private def isBooleanLiteral(expr: Expression): Boolean = expr match {
    case Literal(_: Boolean, BooleanType) => true
    case _ => false
  }
}
