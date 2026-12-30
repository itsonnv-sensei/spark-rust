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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.catalyst.util.{ArrayData, MapData}
import org.apache.spark.sql.execution.{ScalarSubquery => ExecScalarSubquery}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto, TableInsertOperand}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Giữ biểu thức gốc theo số thứ tự để ErrorReplay tìm lại.
 * `hosts` cho JVM tính thay biểu thức chưa có bản Rust.
 */
private[sql] class ExpressionRegistry(
    val subqueryValue: Option[ExecScalarSubquery => Any] = None,
    val hosts: Boolean = false) {
  private val registered = mutable.ArrayBuffer.empty[Expression]
  private val tableInserts = mutable.Map.empty[Int, CheckOverflowInTableInsert]

  def register(expr: Expression): Int = {
    registered += expr
    registered.length - 1
  }

  /** Thay subquery đã biết kết quả bằng hằng. */
  def withoutSubqueries(expr: Expression): Expression =
    subqueryValue.fold(expr)(ScalarSubqueryValue.toLiterals(expr, _))

  /** Vị trí trong mảng chính là `Expression.id` trong protobuf. */
  def expressions: Array[Expression] = registered.toArray

  /** Ghi nhận mọi biểu thức mà `convert` đăng ký là nằm trong phép ép kiểu của lệnh ghi bảng. */
  def insideInsert[A](check: CheckOverflowInTableInsert)(convert: => A): A = {
    val first = registered.length
    val result = convert
    (first until registered.length).foreach(id => tableInserts.getOrElseUpdate(id, check))
    result
  }

  /** Bọc các biểu thức đó để khi tính lại thì lỗi tràn số thành lỗi ghi bảng. */
  def wrapInserts(expressions: Array[Expression]): Array[Expression] =
    expressions.zipWithIndex.map { case (expression, id) =>
      tableInserts.get(id).fold(expression)(TableInsertOperand(expression, _))
    }
}

/** Đổi biểu thức của Spark sang protobuf, theo mục 3 và 4 của HO_TRO.md. */
private[sql] object ExpressionSerde {

  /** Như toProto cho khoá đem so hay xếp, không nhận MAP. */
  def toKeyProto(
      expr: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    TypeSerde.comparable(expr.dataType).flatMap(_ => toProto(expr, input, registry))

  /**
   * `input` là đầu ra của toán tử con. Trả về lý do nếu có bất kỳ phần nào chưa hỗ trợ.
   * `positional` cho phép hàm theo vị trí dòng, chỉ đúng với Project.
   */
  def toProto(
      expr: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry,
      positional: Boolean = false): Either[Fallback, proto.Expression] = {
    if (expr.deterministic || (positional && PositionSerde.allowed(expr))) {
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

/** Subquery trả một giá trị, hoặc một trường khi Spark gộp nhiều subquery thành một struct. */
private[serde] object ScalarSubqueryValue {

  /** Trả về subquery và cách lấy giá trị cần dùng từ kết quả của nó. */
  def unapply(expr: Expression): Option[(ExecScalarSubquery, Any => Any)] = expr match {
    case subquery: ExecScalarSubquery => Some((subquery, value => value))
    case GetStructField(subquery: ExecScalarSubquery, ordinal, _) =>
      Some((subquery, {
        case row: InternalRow if !row.isNullAt(ordinal) => row.get(ordinal, expr.dataType)
        case _ => null
      }))
    case _ => None
  }

  /** Thay mọi subquery bằng hằng, để biểu thức gửi sang executor không kèm kế hoạch. */
  def toLiterals(expr: Expression, values: ExecScalarSubquery => Any): Expression =
    if (expr.exists(_.isInstanceOf[ExecScalarSubquery])) {
      expr.transform {
        case e @ ScalarSubqueryValue(subquery, field) =>
          Literal.create(field(values(subquery)), e.dataType)
      }
    } else {
      expr
    }
}

/** Đổi một cây biểu thức. Lý do được xét từ kiểu, đến biểu thức, rồi các con từ trái sang. */
private class ExpressionConverter(
    input: Seq[Attribute],
    registry: ExpressionRegistry,
    hosts: Boolean = true) {

  private val MaxLiteralElements = 10000

  /** Builder đã điền xong, hoặc lý do trả về Spark. */
  private type Filled = Either[Fallback, proto.Expression.Builder]

  /** Phần chưa có bản Rust được gửi về JVM tính khi được phép, phần bao ngoài vẫn là Rust. */
  def convert(expr: Expression): Either[Fallback, proto.Expression] =
    convertNative(expr) match {
      case Left(reason) if hosts && registry.hosts =>
        HostSerde.toProto(expr, input, registry).toRight(reason)
      case converted => converted
    }

  private def convertNative(expr: Expression): Either[Fallback, proto.Expression] = expr match {
    // Các lớp bọc không đổi giá trị nên chỉ cần gửi biểu thức con
    case Alias(child, _) => convert(child)
    case UnaryPositive(child) => convert(child)
    case c: Collate => convert(c.child)
    case c: Cast if VoidSerde.isNullConstant(c.child) => VoidSerde.nullOf(c, registry)
    case e: IsNull if VoidSerde.isNullConstant(e.child) =>
      VoidSerde.booleanOf(e, true, registry)
    case e: IsNotNull if VoidSerde.isNullConstant(e.child) =>
      VoidSerde.booleanOf(e, false, registry)
    // Spark chỉ đổi thông báo lỗi khi con là Cast
    case check @ CheckOverflowInTableInsert(cast: Cast, _) =>
      // Lỗi của phép ép kiểu phải đi qua `check` nên không gửi riêng nó về JVM
      registry.insideInsert(check)(
        new ExpressionConverter(input, registry, hosts = false).convert(cast))
    case check: CheckOverflowInTableInsert => convert(check.child)
    // Spark thêm vào cột partition kiểu chuỗi trước khi ghi
    case e: Empty2Null if !CollationSerde.unstable(e.child.dataType) =>
      val empty = EqualTo(e.child, Literal.create("", StringType))
      convert(If(empty, Literal(null, e.dataType), e.child))
    case tag: TaggingExpression => convert(tag.child)
    // So sánh và IN chuỗi có collation đổi thành so khoá
    case CollationSerde.Keyed(keyed) => convert(keyed)
    case CollationMoreSerde.CollatedSplit(split) => convert(split)
    case e: In if ScalarMoreSerde.expandsIn(e) => convert(ScalarMoreSerde.expandIn(e))
    // raise_error luôn lỗi nên ép kiểu chỉ cần đổi kiểu khai báo
    case c: Cast if c.child.isInstanceOf[RaiseError] =>
      for {
        child <- convert(c.child)
          .filterOrElse(_.hasScalarFunction, Fallback(FallbackReason.EXPRESSION, "raise_error"))
        target <- TypeSerde.toProto(c.dataType)
      } yield child.toBuilder.setType(target).build()
    case c: Cast if sameType(c.child.dataType, c.dataType) => convert(c.child)
    // STRING và BINARY đều là Binary trong Rust nên chỉ cần đổi kiểu khai báo
    case c: Cast if isBytes(c.child.dataType) && isBytes(c.dataType) =>
      for {
        child <- convert(c.child)
        target <- TypeSerde.toProto(c.dataType)
      } yield child.toBuilder.setType(target).build()
    case c: Cast if IntervalSerde.widens(c.child.dataType, c.dataType) =>
      for {
        child <- convert(c.child)
        target <- TypeSerde.toProto(c.dataType)
      } yield child.toBuilder.setType(target).build()
    case c: Cast if !IntervalSerde.permits(c) =>
      Left(Fallback(FallbackReason.CAST,
        s"${c.child.dataType.catalogString} sang ${c.dataType.catalogString}"))
    case e if !CollationSerde.permits(e) =>
      Left(Fallback(FallbackReason.COLLATION, e.prettyName))
    case e if !IntervalSerde.permits(e) || !CompositeTypes.permits(e) =>
      unsupported(e).map(_.build())
    case _ => TypeSerde.toProto(expr.dataType).flatMap { dataType =>
      // Đăng ký đúng biểu thức gốc để ErrorReplay giữ được vị trí trong câu truy vấn
      val id = registry.register(VariantMoreSerde.replayed(expr))
      val builder = proto.Expression.newBuilder().setId(id).setType(dataType)
      fill(expr, builder).map(_.build())
    }
  }

  private def isBytes(dataType: DataType): Boolean = dataType match {
    case BinaryType | _: StringType => true
    case _ => false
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
      case Literal(value, dataType) => literal(value, dataType).map(l => builder.setLiteral(l))
      case ScalarSubqueryValue(subquery, field) =>
        registry.subqueryValue match {
          case Some(value) =>
            literal(field(value(subquery)), expr.dataType).map(l => builder.setLiteral(l))
          case None => unsupported(expr)
        }

      case e if CalendarIntervalSerde.toFunction(e).isDefined => scalarFunction(e, builder)
      case e: Add => arithmetic(e, ADD, isAdditive, builder)
      case e: Subtract => arithmetic(e, SUBTRACT, isAdditive, builder)
      case e: Multiply => arithmetic(e, MULTIPLY, isNumber, builder)
      case e: Divide => arithmetic(e, DIVIDE, t => isFloating(t) || isDecimal(t), builder)
      case e: IntegralDivide if IntervalSerde.isInterval(e.left.dataType) =>
        scalarFunction(e, builder)
      case e: IntegralDivide =>
        arithmetic(e, INTEGRAL_DIVIDE, t => t == LongType || isDecimal(t), builder)
      case e: Remainder => arithmetic(e, REMAINDER, isNumber, builder)
      case e: Pmod => arithmetic(e, PMOD, isNumber, builder)

      case e: UnaryMinus =>
        unaryArithmetic(e, proto.UnaryArithmetic.Op.NEGATE, e.failOnError, builder)
      case e: Abs => unaryArithmetic(e, proto.UnaryArithmetic.Op.ABS, e.failOnError, builder)
      case e @ (_: NegateOrNull | _: AbsOrNull) if DateTimeSerde.toFunction(e).isDefined =>
        scalarFunction(e, builder)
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

      // pi, e và version là hằng khi luật gộp hằng bị tắt
      case e: LeafMathExpression =>
        literal(e.eval(null), e.dataType).map(l => builder.setLiteral(l))
      case e: org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
          if e.staticObject == classOf[ExpressionImplUtils] &&
            e.functionName == "getSparkVersion" =>
        literal(e.eval(null), e.dataType).map(l => builder.setLiteral(l))
      case e: In => in(e, builder)
      case e: BloomFilterMightContain => BloomSerde.mightContain(e, registry, builder, convert)
      case e: InSet => inSet(e, builder)

      case e: Coalesce => coalesce(e, builder)
      case e: If => caseWhen(e, e.children.tail, builder)
      case e: CaseWhen => caseWhen(e, e.branches.map(_._2) ++ e.elseValue, builder)

      // Biến lambda là cột của đầu vào mở rộng
      case v: NamedLambdaVariable =>
        input.indexWhere(_.exprId == v.exprId) match {
          case -1 => unsupported(expr)
          case index => Right(builder.setColumn(index))
        }
      // array_compact được Spark viết thành filter, ArraySerde nhận riêng cho nhanh
      case e: HigherOrderFunction if ArraySerde.toFunction(e).isEmpty =>
        LambdaSerde.toProto(e, input, registry,
          (child, columns) =>
            new ExpressionConverter(columns, registry, hosts = false).convert(child))
          .map(node => builder.setHigherOrder(node))

      case e: Cast if TimestampNanosSerde.toFunction(e).isDefined => scalarFunction(e, builder)
      case e: Cast if VariantGetSerde.toFunction(e).isDefined => scalarFunction(e, builder)
      case e: Cast if IntervalSerde.toFunction(e).isDefined => scalarFunction(e, builder)
      case e: Cast if NestedCastSerde.toFunction(e).isDefined => scalarFunction(e, builder)
      case e: Cast if NestedCastSerde.isNestedPair(e.child.dataType, e.dataType) =>
        for {
          _ <- carriedTypes(e)
          _ <- NestedCastSerde.check(e)
          child <- convert(e.child)
        } yield builder.setCast(
          proto.Cast.newBuilder().setMode(toMode(e.evalMode)).setChild(child))
      case e: Cast => cast(e, builder)
      case _ => scalarFunction(expr, builder)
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
    val supportsTypes = supportsType(operandType) && (if (isDecimal(operandType)) {
      // Hai vế DECIMAL được khác precision và scale, Rust tự đưa về kiểu kết quả
      isDecimal(expr.right.dataType)
    } else {
      // Kiểu kết quả của div là BIGINT, trùng kiểu toán hạng được hỗ trợ
      sameType(operandType, expr.right.dataType) && sameType(operandType, expr.dataType)
    })
    for {
      _ <- operandTypes(expr)
      _ <- check(supportsTypes, expr)
      _ <- check(supportsMode, expr, FallbackReason.EVAL_MODE)
      left <- convert(expr.left)
      right <- convert(expr.right)
    } yield builder.setBinaryArithmetic(proto.BinaryArithmetic.newBuilder()
      .setOp(op)
      // Spark luôn báo tràn khi cộng trừ INTERVAL, kể cả lúc tắt ANSI
      .setMode(if (IntervalSerde.isInterval(operandType) && expr.evalMode != EvalMode.TRY) {
        proto.EvalMode.ANSI
      } else {
        toMode(expr.evalMode)
      })
      .setLeft(left)
      .setRight(right))
  }

  private def unaryArithmetic(
      expr: UnaryExpression,
      op: proto.UnaryArithmetic.Op,
      failOnError: Boolean,
      builder: proto.Expression.Builder): Filled = {
    val interval = IntervalSerde.isInterval(expr.child.dataType)
    val mode = if (failOnError || interval) proto.EvalMode.ANSI else proto.EvalMode.LEGACY
    for {
      _ <- operandTypes(expr)
      _ <- check(isNumber(expr.child.dataType) || interval, expr)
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
      _ <- comparableTypes(expr)
      _ <- check(sameType(operandType, expr.right.dataType), expr)
      left <- convert(expr.left)
      right <- convert(expr.right)
    } yield builder.setComparison(
      proto.Comparison.newBuilder().setOp(op).setLeft(left).setRight(right))
  }

  /**
   * Gửi chuỗi AND hoặc OR thành cây cân bằng, vì bộ giải mã phía Rust giới hạn số tầng. Thứ tự
   * tính các phần không đổi.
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
      _ <- carriedTypes(expr)
      converted <- convert(child)
    } yield builder.setUnaryPredicate(
      proto.UnaryPredicate.newBuilder().setOp(op).setChild(converted))

  private def in(expr: In, builder: proto.Expression.Builder): Filled = {
    val valueType = expr.value.dataType
    val constants = expr.list.collect {
      case Literal(value, dataType) if sameType(dataType, valueType) => value
    }
    // Danh sách rỗng còn phụ thuộc cấu hình legacy nên để Spark chạy
    val supported = expr.list.nonEmpty && constants.length == expr.list.length
    for {
      _ <- comparableTypes(expr)
      _ <- check(supported, expr)
      value <- convert(expr.value)
      list <- traverse(constants)(literal(_, valueType))
    } yield builder.setIn(proto.In.newBuilder().setValue(value).addAllList(list.asJava))
  }

  private def inSet(expr: InSet, builder: proto.Expression.Builder): Filled =
    for {
      _ <- comparableTypes(expr)
      _ <- check(expr.hset.nonEmpty, expr)
      value <- convert(expr.child)
      list <- traverse(expr.hset.toSeq)(literal(_, expr.child.dataType))
    } yield {
      // Tập không có thứ tự, sắp lại để cùng một biểu thức luôn cho cùng kế hoạch
      val sorted = list.map(item => (item.toString, item)).sortBy(_._1).map(_._2)
      builder.setIn(proto.In.newBuilder().setValue(value).addAllList(sorted.asJava))
    }

  private def coalesce(expr: Coalesce, builder: proto.Expression.Builder): Filled =
    for {
      _ <- carriedTypes(expr)
      _ <- resultTypes(expr, expr.children)
      children <- traverse(expr.children)(convert(_))
    } yield builder.setCoalesce(proto.Coalesce.newBuilder().addAllChildren(children.asJava))

  /** IF và CASE: con xếp theo cặp điều kiện, giá trị, phần lẻ cuối cùng là ELSE. */
  private def caseWhen(
      expr: Expression,
      values: Seq[Expression],
      builder: proto.Expression.Builder): Filled =
    for {
      _ <- carriedTypes(expr)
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

  private def scalarFunction(expr: Expression, builder: proto.Expression.Builder): Filled =
    FunctionSerde.toFunction(expr) match {
      case None => unsupported(expr)
      case Some(selected) =>
        val inputs = selected.toOption.flatMap(_.args).getOrElse(expr.children)
        // Bộ thực thi mà Spark gói vào Invoke không phải là dữ liệu
        val data = inputs.filterNot(_.dataType.isInstanceOf[ObjectType])
        val nested = selected.forall(_.nested)
        for {
          _ <- if (nested) carriedTypes(data) else operandTypes(data)
          function <- selected
          args <- traverse(inputs)(convert(_))
        } yield builder.setScalarFunction(function.toProto(args))
    }

  /** Bảng ở mục 4 của HO_TRO.md. Kiểu đích đã được TypeSerde kiểm tra trước. */
  private def supportsCast(from: DataType, to: DataType): Boolean = from match {
    case BooleanType | _: IntegralType =>
      isNumber(to) || to == BooleanType || to.isInstanceOf[StringType] || to == TimestampType
    case FloatType | DoubleType => isNumber(to) || to == BooleanType || to == TimestampType
    case _: DecimalType =>
      isNumber(to) || to == BooleanType || to.isInstanceOf[StringType] || to == TimestampType
    case DateType =>
      to.isInstanceOf[StringType] || to == TimestampType || to == TimestampNTZType
    case TimestampType =>
      isNumber(to) || to.isInstanceOf[StringType] || to == DateType || to == TimestampNTZType
    case TimestampNTZType =>
      to.isInstanceOf[StringType] || to == DateType || to == TimestampType
    case _: StringType =>
      isNumber(to) || to == BooleanType || to == DateType || to == TimestampType ||
        to == TimestampNTZType
    case _ => false
  }

  private def isFloating(dataType: DataType): Boolean =
    dataType == FloatType || dataType == DoubleType

  private def isAdditive(dataType: DataType): Boolean =
    isNumber(dataType) || IntervalSerde.isInterval(dataType)

  private def isNumber(dataType: DataType): Boolean =
    dataType.isInstanceOf[IntegralType] || isFloating(dataType) || isDecimal(dataType)

  private def isDecimal(dataType: DataType): Boolean = dataType.isInstanceOf[DecimalType]

  private def toMode(mode: EvalMode.Value): proto.EvalMode = mode match {
    case EvalMode.LEGACY => proto.EvalMode.LEGACY
    case EvalMode.ANSI => proto.EvalMode.ANSI
    case EvalMode.TRY => proto.EvalMode.TRY
  }

  /** Kiểu của mọi toán hạng được xét trước điều kiện riêng của biểu thức. */
  private def operandTypes(expr: Expression): Either[Fallback, Unit] =
    operandTypes(expr.children)

  private def operandTypes(operands: Seq[Expression]): Either[Fallback, Unit] =
    traverse(operands)(child => TypeSerde.atomic(child.dataType)).map(_ => ())

  private def comparableTypes(expr: Expression): Either[Fallback, Unit] =
    traverse(expr.children)(child => TypeSerde.comparable(child.dataType)).map(_ => ())

  /** Như operandTypes cho phép tính chỉ chuyển giá trị đi, nên nhận cả ARRAY, MAP và STRUCT. */
  private def carriedTypes(expr: Expression): Either[Fallback, Unit] =
    carriedTypes(expr.children)

  private def carriedTypes(operands: Seq[Expression]): Either[Fallback, Unit] =
    traverse(operands)(child => TypeSerde.toProto(child.dataType)).map(_ => ())

  /** Các nhánh giá trị phải cùng kiểu với kết quả, không tự ép kiểu. */
  private def resultTypes(expr: Expression, values: Seq[Expression]): Either[Fallback, Unit] =
    check(values.forall(v => sameType(v.dataType, expr.dataType)), expr)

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

  private def literal(value: Any, dataType: DataType): Either[Fallback, proto.Literal] = {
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
      case v: Decimal => dataType match {
        // Rust hiểu số này theo scale của kiểu, nên hai scale phải trùng nhau
        case DecimalType.Fixed(_, scale) if scale == v.scale =>
          val unscaled = v.toJavaBigDecimal.unscaledValue().toByteArray
          Right(builder.setBytes(ByteString.copyFrom(unscaled)).build())
        case _ => Left(Fallback(FallbackReason.EXPRESSION, "hằng DECIMAL lệch scale"))
      }
      case v: ArrayData => dataType match {
        case ArrayType(elementType, _) => arrayLiteral(v, elementType)
        case _ => mismatch(value)
      }
      case v: MapData => dataType match {
        case MapType(keyType, valueType, _) =>
          for {
            keys <- arrayLiteral(v.keyArray(), keyType)
            values <- arrayLiteral(v.valueArray(), valueType)
          } yield items(Seq(keys, values))
        case _ => mismatch(value)
      }
      case v: InternalRow => dataType match {
        case StructType(fields) =>
          traverse(fields.toSeq.zipWithIndex) { case (field, i) =>
            literal(if (v.isNullAt(i)) null else v.get(i, field.dataType), field.dataType)
          }.map(items)
        case _ => mismatch(value)
      }
      case other => (CompositeTypes.split(other), dataType) match {
        case (Some(parts), CompositeTypes(types)) =>
          literal(parts, StructType(types.map(StructField("", _))))
        case _ => mismatch(other)
      }
    }
  }

  private def mismatch(value: Any): Either[Fallback, proto.Literal] =
    Left(Fallback(FallbackReason.EXPRESSION, value.getClass.getSimpleName))

  /** Mảng hằng quá dài sẽ được nhân lên theo số dòng của batch nên để Spark chạy. */
  private def arrayLiteral(
      array: ArrayData,
      elementType: DataType): Either[Fallback, proto.Literal] = {
    val length = array.numElements()
    if (length > MaxLiteralElements) {
      Left(Fallback(FallbackReason.EXPRESSION, s"hằng có $length phần tử"))
    } else {
      traverse(0 until length) { i =>
        literal(if (array.isNullAt(i)) null else array.get(i, elementType), elementType)
      }.map(items)
    }
  }

  private def items(values: Seq[proto.Literal]): proto.Literal = {
    val list = proto.Literal.Items.newBuilder().addAllValues(values.asJava)
    proto.Literal.newBuilder().setItems(list).build()
  }

  private def unsupported(expr: Expression): Filled =
    Left(Fallback(FallbackReason.EXPRESSION, expr.prettyName))
}
