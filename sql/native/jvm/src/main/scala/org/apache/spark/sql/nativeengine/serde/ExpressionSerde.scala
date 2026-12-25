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

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import com.google.protobuf.ByteString

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Giữ biểu thức gốc theo số thứ tự gửi cho Rust, để ErrorReplay tìm lại khi có lỗi. */
private[sql] class ExpressionRegistry {
  private val registered = mutable.ArrayBuffer.empty[Expression]

  def register(expr: Expression): Int = {
    registered += expr
    registered.length - 1
  }

  /** Vị trí trong mảng chính là `Expression.id` trong protobuf. */
  def expressions: Array[Expression] = registered.toArray
}

/** Đổi biểu thức của Spark sang protobuf, theo mục 3 và 4 của HO_TRO.md. */
private[sql] object ExpressionSerde {

  /** `input` là đầu ra của toán tử con. Trả về lý do nếu có bất kỳ phần nào chưa hỗ trợ. */
  def toProto(
      expr: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    if (expr.deterministic) {
      new ExpressionConverter(input, registry).convert(expr)
    } else {
      // Nêu đúng phần gây ra tính không tất định, không phải biểu thức bao ngoài
      val source = expr.collectFirst {
        case e if !e.deterministic && e.children.forall(_.deterministic) => e
      }
      Left(Fallback(FallbackReason.NON_DETERMINISTIC, source.getOrElse(expr).prettyName))
    }
  }
}

/** Đổi một cây biểu thức. Lý do được xét từ kiểu, đến biểu thức, rồi các con từ trái sang. */
private class ExpressionConverter(input: Seq[Attribute], registry: ExpressionRegistry) {

  /** Builder đã điền xong, hoặc lý do trả về Spark. */
  private type Filled = Either[Fallback, proto.Expression.Builder]

  def convert(expr: Expression): Either[Fallback, proto.Expression] = expr match {
    // Các lớp bọc không đổi giá trị nên chỉ cần gửi biểu thức con
    case Alias(child, _) => convert(child)
    case UnaryPositive(child) => convert(child)
    case c: Cast if sameType(c.child.dataType, c.dataType) => convert(c.child)
    case _ => TypeSerde.toProto(expr.dataType).flatMap { dataType =>
      // Đăng ký đúng biểu thức gốc để ErrorReplay giữ được vị trí trong câu truy vấn
      val builder = proto.Expression.newBuilder().setId(registry.register(expr)).setType(dataType)
      fill(expr, builder).map(_.build())
    }
  }

  /** Điền phần riêng của từng loại biểu thức. */
  private def fill(expr: Expression, builder: proto.Expression.Builder): Filled = {
    import proto.BinaryArithmetic.Op._
    import proto.Comparison.Op._

    expr match {
      case a: Attribute =>
        input.indexWhere(_.exprId == a.exprId) match {
          case -1 => unsupported(expr)
          case index => Right(builder.setColumn(index))
        }
      case Literal(value, _) => literal(value).map(l => builder.setLiteral(l))

      case e: Add => arithmetic(e, ADD, isNumber, builder)
      case e: Subtract => arithmetic(e, SUBTRACT, isNumber, builder)
      case e: Multiply => arithmetic(e, MULTIPLY, isNumber, builder)
      case e: Divide => arithmetic(e, DIVIDE, isFloating, builder)
      case e: IntegralDivide => arithmetic(e, INTEGRAL_DIVIDE, _ == LongType, builder)
      case e: Remainder => arithmetic(e, REMAINDER, isNumber, builder)
      case e: Pmod => arithmetic(e, PMOD, isNumber, builder)

      case e: UnaryMinus =>
        unaryArithmetic(e, proto.UnaryArithmetic.Op.NEGATE, e.failOnError, builder)
      case e: Abs => unaryArithmetic(e, proto.UnaryArithmetic.Op.ABS, e.failOnError, builder)
      case e @ (_: NegateOrNull | _: AbsOrNull) => tryUnaryArithmetic(e)

      case e: EqualTo => comparison(e, EQUAL, builder)
      case e: EqualNullSafe => comparison(e, EQUAL_NULL_SAFE, builder)
      case e: LessThan => comparison(e, LESS_THAN, builder)
      case e: LessThanOrEqual => comparison(e, LESS_THAN_OR_EQUAL, builder)
      case e: GreaterThan => comparison(e, GREATER_THAN, builder)
      case e: GreaterThanOrEqual => comparison(e, GREATER_THAN_OR_EQUAL, builder)

      case e: And => logical(e, proto.Logical.Op.AND, builder)
      case e: Or => logical(e, proto.Logical.Op.OR, builder)
      case e: Not => predicate(e, e.child, proto.UnaryPredicate.Op.NOT, builder)
      case e: IsNull => predicate(e, e.child, proto.UnaryPredicate.Op.IS_NULL, builder)
      case e: IsNotNull => predicate(e, e.child, proto.UnaryPredicate.Op.IS_NOT_NULL, builder)

      case e: In => in(e, builder)
      case e: InSet => inSet(e, builder)

      case e: Coalesce => coalesce(e, builder)
      case e: If => caseWhen(e, e.children.tail, builder)
      case e: CaseWhen => caseWhen(e, e.branches.map(_._2) ++ e.elseValue, builder)

      case e: Cast => cast(e, builder)
      case _ => unsupported(expr)
    }
  }

  private def arithmetic(
      expr: BinaryArithmetic,
      op: proto.BinaryArithmetic.Op,
      supportsType: DataType => Boolean,
      builder: proto.Expression.Builder): Filled = {
    val operandType = expr.left.dataType
    // IntegralDivide và Pmod không có chế độ TRY
    val supportsMode = expr.evalMode != EvalMode.TRY || (expr match {
      case _: IntegralDivide | _: Pmod => false
      case _ => true
    })
    // Kiểu kết quả của div là BIGINT, trùng kiểu toán hạng được hỗ trợ
    val supportsTypes = supportsType(operandType) &&
      sameType(operandType, expr.right.dataType) && sameType(operandType, expr.dataType)
    for {
      _ <- operandTypes(expr)
      _ <- check(supportsTypes, expr)
      _ <- check(supportsMode, expr, FallbackReason.EVAL_MODE)
      left <- convert(expr.left)
      right <- convert(expr.right)
    } yield builder.setBinaryArithmetic(proto.BinaryArithmetic.newBuilder()
      .setOp(op)
      .setMode(toMode(expr.evalMode))
      .setLeft(left)
      .setRight(right))
  }

  private def unaryArithmetic(
      expr: UnaryExpression,
      op: proto.UnaryArithmetic.Op,
      failOnError: Boolean,
      builder: proto.Expression.Builder): Filled = {
    val mode = if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY
    for {
      _ <- operandTypes(expr)
      _ <- check(isNumber(expr.child.dataType), expr)
      child <- convert(expr.child)
    } yield builder.setUnaryArithmetic(
      proto.UnaryArithmetic.newBuilder().setOp(op).setMode(mode).setChild(child))
  }

  /** try_negative và try_abs: số nguyên là sai chế độ, kiểu khác là chưa hỗ trợ. */
  private def tryUnaryArithmetic(expr: Expression): Filled =
    operandTypes(expr).flatMap { _ =>
      val integral = expr.children.forall(_.dataType.isInstanceOf[IntegralType])
      val reason = if (integral) FallbackReason.EVAL_MODE else FallbackReason.EXPRESSION
      Left(Fallback(reason, expr.prettyName))
    }

  private def comparison(
      expr: BinaryComparison,
      op: proto.Comparison.Op,
      builder: proto.Expression.Builder): Filled = {
    val operandType = expr.left.dataType
    for {
      _ <- operandTypes(expr)
      _ <- check(!isDecimal(operandType) && sameType(operandType, expr.right.dataType), expr)
      left <- convert(expr.left)
      right <- convert(expr.right)
    } yield builder.setComparison(
      proto.Comparison.newBuilder().setOp(op).setLeft(left).setRight(right))
  }

  /**
   * Gửi chuỗi AND hoặc OR liền nhau thành cây cân bằng, vì bộ giải mã phía Rust giới hạn số tầng.
   * Mỗi phần vẫn chỉ được tính ở các dòng mà chưa phần nào trước nó quyết định kết quả.
   */
  private def logical(
      expr: BinaryOperator,
      op: proto.Logical.Op,
      builder: proto.Expression.Builder): Filled = {
    def tree(parts: Seq[proto.Expression]): proto.Expression =
      if (parts.length == 1) {
        parts.head
      } else {
        proto.Expression.newBuilder()
          .setId(registry.register(expr)).setType(builder.getType).setLogical(node(parts)).build()
      }

    def node(parts: Seq[proto.Expression]): proto.Logical.Builder = {
      val (left, right) = parts.splitAt(parts.length / 2)
      proto.Logical.newBuilder().setOp(op).setLeft(tree(left)).setRight(tree(right))
    }

    val parts = mutable.ArrayBuffer.empty[Expression]
    def flatten(part: Expression): Unit = part match {
      case same: BinaryOperator if same.getClass == expr.getClass =>
        flatten(same.left)
        flatten(same.right)
      case other => parts += other
    }
    flatten(expr)
    traverse(parts.toSeq)(convert(_)).map(converted => builder.setLogical(node(converted)))
  }

  /** NOT, IS NULL và IS NOT NULL. */
  private def predicate(
      expr: Expression,
      child: Expression,
      op: proto.UnaryPredicate.Op,
      builder: proto.Expression.Builder): Filled =
    for {
      _ <- operandTypes(expr)
      _ <- check(!isDecimal(child.dataType), expr)
      converted <- convert(child)
    } yield builder.setUnaryPredicate(
      proto.UnaryPredicate.newBuilder().setOp(op).setChild(converted))

  private def in(expr: In, builder: proto.Expression.Builder): Filled = {
    val valueType = expr.value.dataType
    val constants = expr.list.collect {
      case Literal(value, dataType) if sameType(dataType, valueType) => value
    }
    // Danh sách rỗng còn phụ thuộc cấu hình legacy nên để Spark chạy
    val supported = expr.list.nonEmpty && constants.length == expr.list.length &&
      !isDecimal(valueType)
    for {
      _ <- operandTypes(expr)
      _ <- check(supported, expr)
      value <- convert(expr.value)
      list <- traverse(constants)(literal)
    } yield builder.setIn(proto.In.newBuilder().setValue(value).addAllList(list.asJava))
  }

  private def inSet(expr: InSet, builder: proto.Expression.Builder): Filled =
    for {
      _ <- operandTypes(expr)
      _ <- check(expr.hset.nonEmpty && !isDecimal(expr.child.dataType), expr)
      value <- convert(expr.child)
      list <- traverse(expr.hset.toSeq)(literal)
    } yield {
      // Tập không có thứ tự, sắp lại để cùng một biểu thức luôn cho cùng kế hoạch
      val sorted = list.sortBy(_.toString)
      builder.setIn(proto.In.newBuilder().setValue(value).addAllList(sorted.asJava))
    }

  private def coalesce(expr: Coalesce, builder: proto.Expression.Builder): Filled =
    for {
      _ <- operandTypes(expr)
      _ <- resultTypes(expr, expr.children)
      children <- traverse(expr.children)(convert(_))
    } yield builder.setCoalesce(proto.Coalesce.newBuilder().addAllChildren(children.asJava))

  /** IF và CASE: con xếp theo cặp điều kiện, giá trị, phần lẻ cuối cùng là ELSE. */
  private def caseWhen(
      expr: Expression,
      values: Seq[Expression],
      builder: proto.Expression.Builder): Filled =
    for {
      _ <- operandTypes(expr)
      _ <- resultTypes(expr, values)
      children <- traverse(expr.children)(convert(_))
    } yield {
      val node = proto.CaseWhen.newBuilder()
      children.take(children.length / 2 * 2).grouped(2).foreach { pair =>
        node.addBranches(
          proto.CaseWhen.Branch.newBuilder().setCondition(pair.head).setValue(pair.last))
      }
      if (children.length % 2 == 1) {
        node.setOtherwise(children.last)
      }
      builder.setCaseWhen(node)
    }

  private def cast(expr: Cast, builder: proto.Expression.Builder): Filled = {
    val from = expr.child.dataType
    val to = expr.dataType
    for {
      _ <- operandTypes(expr)
      _ <- Either.cond(supportsCast(from, to), (),
        Fallback(FallbackReason.CAST, s"${from.catalogString} sang ${to.catalogString}"))
      child <- convert(expr.child)
    } yield builder.setCast(
      proto.Cast.newBuilder().setMode(toMode(expr.evalMode)).setChild(child))
  }

  /** Bảng ở mục 4 của HO_TRO.md. Kiểu đích đã được TypeSerde kiểm tra trước. */
  private def supportsCast(from: DataType, to: DataType): Boolean = from match {
    case BooleanType | _: IntegralType =>
      isNumber(to) || to == BooleanType || to.isInstanceOf[StringType]
    case FloatType | DoubleType => isNumber(to) || to == BooleanType
    case DateType => to.isInstanceOf[StringType]
    case _ => false
  }

  private def isFloating(dataType: DataType): Boolean =
    dataType == FloatType || dataType == DoubleType

  private def isNumber(dataType: DataType): Boolean =
    dataType.isInstanceOf[IntegralType] || isFloating(dataType)

  private def isDecimal(dataType: DataType): Boolean = dataType.isInstanceOf[DecimalType]

  private def toMode(mode: EvalMode.Value): proto.EvalMode = mode match {
    case EvalMode.LEGACY => proto.EvalMode.LEGACY
    case EvalMode.ANSI => proto.EvalMode.ANSI
    case EvalMode.TRY => proto.EvalMode.TRY
  }

  /** Kiểu của mọi toán hạng được xét trước điều kiện riêng của biểu thức. */
  private def operandTypes(expr: Expression): Either[Fallback, Unit] =
    traverse(expr.children)(child => TypeSerde.toProto(child.dataType)).map(_ => ())

  /** Các nhánh giá trị phải cùng kiểu với kết quả, không tự ép kiểu. */
  private def resultTypes(expr: Expression, values: Seq[Expression]): Either[Fallback, Unit] =
    check(
      !isDecimal(expr.dataType) && values.forall(v => sameType(v.dataType, expr.dataType)),
      expr)

  private def check(
      condition: Boolean,
      expr: Expression,
      reason: FallbackReason.Value = FallbackReason.EXPRESSION): Either[Fallback, Unit] =
    Either.cond(condition, (), Fallback(reason, expr.prettyName))

  /** Đổi lần lượt từ trái sang, dừng ở lý do đầu tiên. */
  private def traverse[A, B](items: Seq[A])(
      f: A => Either[Fallback, B]): Either[Fallback, Vector[B]] =
    items.foldLeft[Either[Fallback, Vector[B]]](Right(Vector.empty)) { (done, item) =>
      done.flatMap(results => f(item).map(results :+ _))
    }

  private def literal(value: Any): Either[Fallback, proto.Literal] = {
    val builder = proto.Literal.newBuilder()
    value match {
      case null => Right(builder.build())
      case v: Boolean => Right(builder.setBoolean(v).build())
      case v: Byte => Right(builder.setIntegral(v).build())
      case v: Short => Right(builder.setIntegral(v).build())
      case v: Int => Right(builder.setIntegral(v).build())
      case v: Long => Right(builder.setIntegral(v).build())
      case v: Float => Right(builder.setFloat(v).build())
      case v: Double => Right(builder.setDouble(v).build())
      case v: UTF8String => Right(builder.setBytes(ByteString.copyFrom(v.getBytes)).build())
      case v: Array[Byte] => Right(builder.setBytes(ByteString.copyFrom(v)).build())
      case v: Decimal =>
        val unscaled = v.toJavaBigDecimal.unscaledValue().toByteArray
        Right(builder.setBytes(ByteString.copyFrom(unscaled)).build())
      case other => Left(Fallback(FallbackReason.EXPRESSION, other.getClass.getSimpleName))
    }
  }

  private def unsupported(expr: Expression): Filled =
    Left(Fallback(FallbackReason.EXPRESSION, expr.prettyName))
}
