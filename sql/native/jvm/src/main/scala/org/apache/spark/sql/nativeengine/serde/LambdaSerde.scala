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

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Hàm bậc cao. Thân lambda được đổi trên các cột ngoài mà nó dùng, rồi tới các biến lambda. */
private[sql] object LambdaSerde {

  import proto.HigherOrder.Function
  import proto.HigherOrder.Function._

  /** Đổi một biểu thức với danh sách cột đầu vào cho trước. */
  type Convert = (Expression, Seq[Attribute]) => Either[Fallback, proto.Expression]

  private type Built = Either[Fallback, proto.HigherOrder.Builder]

  def toProto(
      expr: HigherOrderFunction,
      input: Seq[Attribute],
      registry: ExpressionRegistry,
      convert: Convert): Built = {
    // Hàm không sinh mã thì cả cây bên dưới chạy bằng eval
    if (expr.isInstanceOf[CodegenFallback]) {
      expr.foreach {
        case map: CreateMap => map.setTagValue(AccessSerde.Interpreted, ())
        case sort: MapSort => sort.setTagValue(AccessSerde.Interpreted, ())
        case _ =>
      }
    }

    def build(function: Function, args: Seq[Expression], lambdas: Seq[Expression]): Built =
      node(function, args, lambdas, input, convert)

    expr match {
      case e: ArrayTransform =>
        build(ARRAY_TRANSFORM, Seq(e.argument), Seq(e.function))
          .map(_.setWithIndex(hasIndex(e.function)))
      case e: ArrayFilter =>
        build(ARRAY_FILTER, Seq(e.argument), Seq(e.function))
          .map(_.setWithIndex(hasIndex(e.function)))
      case e: ArrayExists =>
        build(ARRAY_EXISTS, Seq(e.argument), Seq(e.function))
          .map(_.setThreeValued(e.followThreeValuedLogic))
      case e: ArrayForAll => build(ARRAY_FOR_ALL, Seq(e.argument), Seq(e.function))
      case e: ArrayAggregate =>
        build(ARRAY_AGGREGATE, Seq(e.argument, e.zero), Seq(e.merge, e.finish))
      case e: ZipWith => build(ZIP_WITH, Seq(e.left, e.right), Seq(e.function))
      case e: MapFilter => build(MAP_FILTER, Seq(e.argument), Seq(e.function))
      case e: TransformValues => build(TRANSFORM_VALUES, Seq(e.argument), Seq(e.function))
      case e: TransformKeys =>
        build(TRANSFORM_KEYS, Seq(e.argument), Seq(e.function))
          .flatMap(transformKeys(e, _, registry))
      case e: MapZipWith =>
        // Tắt bộ sưu tập Java thì Spark ghép khoá số thực theo luật khác
        val supported = !isFloating(e.keyType) || SQLConf.get.mapZipWithUsesJavaCollections
        check(supported, e).flatMap(_ => build(MAP_ZIP_WITH, Seq(e.left, e.right), Seq(e.function)))
      case e: ArraySort => arraySort(e, input, convert)
      case _ => Left(Fallback(FallbackReason.EXPRESSION, expr.prettyName))
    }
  }

  private def node(
      function: Function,
      args: Seq[Expression],
      lambdas: Seq[Expression],
      input: Seq[Attribute],
      convert: Convert): Built = {
    val functions = lambdas.map(_.asInstanceOf[LambdaFunction])
    val references = AttributeSet.fromAttributeSets(functions.map(_.references))
    val outer = input.zipWithIndex.filter { case (a, _) => references.contains(a) }
    val columns = outer.map(_._1)
    for {
      converted <- traverse(args)(convert(_, input))
      bodies <- traverse(functions) { lambda =>
        convert(lambda.function, columns ++ lambda.arguments.map(_.toAttribute))
      }
    } yield {
      val builder = proto.HigherOrder.newBuilder()
        .setFunction(function)
        .addAllArgs(converted.asJava)
        .addAllLambdas(bodies.asJava)
      outer.foreach { case (_, index) => builder.addOuterColumns(index) }
      builder
    }
  }

  /** Lỗi khoá null hoặc trùng được ném lại bằng map_from_arrays, cùng bộ dựng map của Spark. */
  private def transformKeys(
      expr: TransformKeys,
      builder: proto.HigherOrder.Builder,
      registry: ExpressionRegistry): Built = {
    val keyType = expr.function.dataType
    val conf = SQLConf.get
    val supported = !isFloating(keyType) || !conf.getConf(SQLConf.DISABLE_MAP_KEY_NORMALIZATION)
    check(supported, expr).map { _ =>
      val surrogate = MapFromArrays(
        Literal(null, ArrayType(keyType)),
        Literal(null, ArrayType(expr.valueType)))
      val lastWin =
        conf.getConf(SQLConf.MAP_KEY_DEDUP_POLICY) == SQLConf.MapKeyDedupPolicy.LAST_WIN
      builder.setErrorId(registry.register(surrogate)).setLastWin(lastWin)
    }
  }

  /** Chỉ nhận hàm so tăng hoặc giảm, gồm hàm mặc định. Hàm so không được tính ở Rust. */
  private def arraySort(expr: ArraySort, input: Seq[Attribute], convert: Convert): Built = {
    val order = expr.function match {
      case LambdaFunction(body, Seq(l: NamedLambdaVariable, r: NamedLambdaVariable), _) =>
        sortOrder(body, l, r)
      case _ => None
    }
    order match {
      case Some((descending, nullsFirst)) =>
        convert(expr.argument, input).map { argument =>
          proto.HigherOrder.newBuilder()
            .setFunction(ARRAY_SORT)
            .addArgs(argument)
            .setDescending(descending)
            .setNullsFirst(nullsFirst)
        }
      case None => Left(Fallback(FallbackReason.EXPRESSION, expr.prettyName))
    }
  }

  /** Tính thử hàm so trên mọi quan hệ có thể của hai phần tử, trả chiều và vị trí null. */
  private def sortOrder(
      body: Expression,
      left: NamedLambdaVariable,
      right: NamedLambdaVariable): Option[(Boolean, Boolean)] = {
    def sign(leftNull: Boolean, rightNull: Boolean, order: Int): Option[Int] =
      new ComparatorValue(left.exprId, right.exprId, leftNull, rightNull, order)
        .eval(body)
        .collect { case v: Int => Integer.signum(v) }

    (sign(false, false, -1), sign(false, false, 0), sign(false, false, 1)) match {
      case (Some(less), Some(0), Some(greater)) if less != 0 && greater == -less =>
        val descending = less > 0
        if (!left.nullable && !right.nullable) {
          Some((descending, false))
        } else {
          (sign(true, true, 0), sign(true, false, 0), sign(false, true, 0)) match {
            case (Some(0), Some(l), Some(r)) if l != 0 && r == -l => Some((descending, l < 0))
            case _ => None
          }
        }
      case _ => None
    }
  }

  /** Giá trị của hàm so khi biết phần tử nào null và thứ tự của chúng. None là không hiểu. */
  private class ComparatorValue(
      left: ExprId,
      right: ExprId,
      leftNull: Boolean,
      rightNull: Boolean,
      order: Int) {

    def eval(expr: Expression): Option[Any] = expr match {
      case Literal(value, BooleanType | IntegerType) => Some(value)
      case IsNull(v: NamedLambdaVariable) => isNull(v)
      case IsNotNull(v: NamedLambdaVariable) => isNull(v).map(!_)
      case e @ (_: LessThan | _: LessThanOrEqual | _: GreaterThan | _: GreaterThanOrEqual |
          _: EqualTo) => compare(e.asInstanceOf[BinaryComparison])
      case Not(child) =>
        eval(child).map(v => if (v == null) null else v != true)
      case And(a, b) => logical(a, b, decides = false)
      case Or(a, b) => logical(a, b, decides = true)
      case If(condition, yes, no) =>
        eval(condition).flatMap(v => eval(if (v == true) yes else no))
      case CaseWhen(branches, otherwise) => caseWhen(branches, otherwise)
      case Coalesce(children) => coalesce(children)
      case tag: TaggingExpression => eval(tag.child)
      case _ => None
    }

    private def isNull(v: NamedLambdaVariable): Option[Boolean] =
      if (v.exprId == left) {
        Some(leftNull)
      } else if (v.exprId == right) {
        Some(rightNull)
      } else {
        None
      }

    private def compare(e: BinaryComparison): Option[Any] = (e.left, e.right) match {
      case (a: NamedLambdaVariable, b: NamedLambdaVariable)
          if Set(a.exprId, b.exprId) == Set(left, right) && a.exprId != b.exprId =>
        val o = if (a.exprId == left) order else -order
        val value: Any = if (leftNull || rightNull) {
          null
        } else {
          e match {
            case _: LessThan => o < 0
            case _: LessThanOrEqual => o <= 0
            case _: GreaterThan => o > 0
            case _: GreaterThanOrEqual => o >= 0
            case _ => o == 0
          }
        }
        Some(value)
      case _ => None
    }

    /** `decides` là giá trị quyết định ngay kết quả, false với AND và true với OR. */
    private def logical(a: Expression, b: Expression, decides: Boolean): Option[Any] =
      for {
        x <- eval(a)
        y <- eval(b)
      } yield {
        val value: Any = if (x == decides || y == decides) {
          decides
        } else if (x == null || y == null) {
          null
        } else {
          !decides
        }
        value
      }

    private def caseWhen(
        branches: Seq[(Expression, Expression)],
        otherwise: Option[Expression]): Option[Any] = branches.headOption match {
      case Some((condition, value)) =>
        eval(condition).flatMap { v =>
          if (v == true) eval(value) else caseWhen(branches.tail, otherwise)
        }
      case None => otherwise.map(eval).getOrElse(Some(null))
    }

    private def coalesce(children: Seq[Expression]): Option[Any] = children.headOption match {
      case Some(child) =>
        eval(child).flatMap(v => if (v == null) coalesce(children.tail) else Some(v))
      case None => Some(null)
    }
  }

  private def hasIndex(function: Expression): Boolean = function match {
    case LambdaFunction(_, arguments, _) => arguments.length == 2
    case _ => false
  }

  private def isFloating(dataType: DataType): Boolean =
    dataType == FloatType || dataType == DoubleType

  private def check(condition: Boolean, expr: Expression): Either[Fallback, Unit] =
    Either.cond(condition, (), Fallback(FallbackReason.EXPRESSION, expr.prettyName))

  /** Đổi lần lượt từ trái sang, dừng ở lý do đầu tiên. */
  private def traverse[A, B](items: Seq[A])(
      f: A => Either[Fallback, B]): Either[Fallback, Vector[B]] =
    items.foldLeft[Either[Fallback, Vector[B]]](Right(Vector.empty)) { (done, item) =>
      done.flatMap(results => f(item).map(results :+ _))
    }
}
