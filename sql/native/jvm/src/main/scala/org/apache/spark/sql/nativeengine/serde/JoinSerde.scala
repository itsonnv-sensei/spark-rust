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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{And, Coalesce, Expression, ExprUtils}
import org.apache.spark.sql.catalyst.expressions.{LeafExpression, Literal}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.optimizer.BuildLeft
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, InnerLike, JoinType, LeftAnti}
import org.apache.spark.sql.catalyst.plans.{LeftOuter, LeftSemi, LeftSingle, RightOuter}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec}
import org.apache.spark.sql.execution.joins.HashJoin
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.{BooleanType, DataType, StructField, StructType}

/** Byte của JoinTable, schema luồng bên dựng và biểu thức khoá theo số thứ tự. */
private[sql] case class SerializedTable(
    definition: Array[Byte],
    schema: StructType,
    expressions: Array[Expression])

/** Không có con. Tính thì ném đúng lỗi Spark khi left single join khớp hơn một dòng. */
private[sql] case class SingleJoinViolation() extends LeafExpression with CodegenFallback {
  override def nullable: Boolean = true
  override def dataType: DataType = BooleanType
  override def eval(input: InternalRow): Any =
    throw QueryExecutionErrors.scalarSubqueryReturnsMultipleRows()
}

/** Đổi BroadcastHashJoinExec sang protobuf và xử lý chung cho mọi phép nối với broadcast. */
private[sql] object JoinSerde {

  private val TableVersion = 1

  /** Phép nối có một bên dựng được broadcast. */
  def isBroadcastJoin(plan: SparkPlan): Boolean = plan match {
    case _: BroadcastHashJoinExec | _: BroadcastNestedLoopJoinExec => true
    case _ => false
  }

  /** Vị trí con mà chuỗi đi tiếp. Toán tử một con luôn là 0. */
  def streamedIndex(plan: SparkPlan): Int = plan match {
    case join: BroadcastHashJoinExec if join.buildSide == BuildLeft => 1
    case join: BroadcastNestedLoopJoinExec if join.buildSide == BuildLeft => 1
    case _ => 0
  }

  def streamed(plan: SparkPlan): SparkPlan = plan.children(streamedIndex(plan))

  def build(join: SparkPlan): SparkPlan = join.children(1 - streamedIndex(join))

  /** (khoá bên quét, khoá bên dựng) ở dạng gốc, không phải dạng đã nén thành một số long. */
  private def keys(join: BroadcastHashJoinExec): (Seq[Expression], Seq[Expression]) =
    if (join.buildSide == BuildLeft) {
      (join.rightKeys, join.leftKeys)
    } else {
      (join.leftKeys, join.rightKeys)
    }

  /** `table` là vị trí bảng của phép nối này trong mảng tables. */
  def toProto(
      join: BroadcastHashJoinExec,
      table: Int,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.HashJoin] = {
    joinType(join).left.map(Seq(_)).flatMap { kind =>
      val input = streamed(join).output
      val (keyErrors, streamedKeys) =
        keys(join)._1.partitionMap(ExpressionSerde.toKeyProto(_, input, registry))
      val condition =
        splitCondition(join.conf, join.joinType, streamed(join), join.condition)
          .map(ExpressionSerde.toProto(_, input ++ build(join).output, registry))
      // Khoá bên dựng cũng phải được hỗ trợ
      val tableErrors = this.table(join, join.conf).left.getOrElse(Nil)
      val errors = keyErrors ++ condition.flatMap(_.left.toOption) ++ tableErrors ++
        unsafeReasons(join)
      if (errors.nonEmpty) {
        Left(errors.distinct)
      } else {
        val builder = proto.HashJoin.newBuilder()
          .setType(kind)
          .setTable(table)
          .addAllKeys(streamedKeys.asJava)
          .setBuildFirst(join.buildSide == BuildLeft)
          .setNullAware(join.isNullAwareAntiJoin)
        condition.flatMap(_.toOption).foreach(builder.setCondition)
        if (join.joinType == LeftSingle) {
          builder.setSingleErrorId(registry.register(SingleJoinViolation()))
        }
        Right(builder.build())
      }
    }
  }

  /** Spark tính trước phần chỉ đọc bên quét, phần đó không true thì bỏ qua phần còn lại. */
  def splitCondition(conf: SQLConf, joinType: JoinType, streamed: SparkPlan,
      condition: Option[Expression]): Option[Expression] = {
    val splits = conf.splitStreamedSideJoinCondition && (joinType match {
      case LeftAnti | LeftOuter | RightOuter | _: ExistenceJoin => true
      case _ => false
    })
    condition.map {
      case full if splits && !ExprUtils.canEvaluateUnconditionally(full) =>
        val (first, rest) = conjuncts(full).partition { p =>
          ExprUtils.canEvaluateUnconditionally(p) && p.references.subsetOf(streamed.outputSet)
        }
        first.reduceOption(And).fold(full) { guard =>
          val checked: Expression = Coalesce(Seq(guard, Literal.FalseLiteral))
          (checked +: rest.reduceOption(And).toSeq).reduceLeft(And(_, _))
        }
      case full => full
    }
  }

  private def conjuncts(e: Expression): Seq[Expression] = e match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other => Seq(other)
  }

  private def joinType(join: BroadcastHashJoinExec): Either[Fallback, proto.HashJoin.Type] = {
    import proto.HashJoin.Type._

    val buildsRight = join.buildSide != BuildLeft
    join.joinType match {
      case _: InnerLike => Right(INNER)
      case LeftOuter if buildsRight => Right(OUTER)
      case LeftSingle if buildsRight => Right(OUTER)
      case RightOuter if !buildsRight => Right(OUTER)
      case LeftSemi if buildsRight => Right(SEMI)
      case LeftAnti if buildsRight => Right(ANTI)
      case _: ExistenceJoin if buildsRight => Right(EXISTENCE)
      case other =>
        Left(Fallback(FallbackReason.OPERATOR, s"${join.nodeName} $other ${join.buildSide}"))
    }
  }

  /** Những chỗ mà thứ tự tính của Spark khiến engine có thể báo lỗi khác. */
  private def unsafeReasons(join: BroadcastHashJoinExec): Seq[Fallback] = {
    // Khoá nén thành long thì Spark không tính khoá sau khi một khoá đứng trước là null
    val (streamedKeys, buildKeys) = keys(join)
    val skipped = Seq(streamedKeys, buildKeys).exists { side =>
      side.length > 1 && HashJoin.rewriteKeyExpr(side).length == 1 &&
        side.indices.tail.exists { i =>
          !ExprUtils.canEvaluateUnconditionally(side(i)) && side.take(i).exists(_.nullable)
        }
    }
    if (skipped) Seq(Fallback(FallbackReason.EXPRESSION, "khoá nối có thể lỗi")) else Nil
  }

  /** Cùng bảng nhưng báo cho engine rằng Spark đã biết bên dựng rỗng. */
  def knownEmpty(table: SerializedTable): SerializedTable =
    rewrite(table)(_.setKnownEmpty(true))

  /** Cùng bảng nhưng báo cho engine rằng bên dựng của NOT IN có khoá null. */
  def withNullKey(table: SerializedTable): SerializedTable =
    rewrite(table)(_.setHasNullKey(true))

  private def rewrite(table: SerializedTable)(
      change: proto.JoinTable.Builder => proto.JoinTable.Builder): SerializedTable =
    table.copy(definition =
      change(proto.JoinTable.parseFrom(table.definition).toBuilder).build().toByteArray)

  /** Đánh số lại tên cột để các phép nối chỉ khác tên cột dùng chung được một bảng. */
  def table(join: SparkPlan, conf: SQLConf): Either[Seq[Fallback], SerializedTable] = {
    val output = build(join).output
    val dataKeys = join match {
      case hash: BroadcastHashJoinExec => keys(hash)._2
      case _ => NestedLoopSerde.Keys
    }
    val renamed = output.zipWithIndex.map { case (a, i) => a.withName(s"c$i") }
    val registry = new ExpressionRegistry
    val (fieldErrors, fields) = renamed.partitionMap(a => TypeSerde.toProto(a))
    val (keyErrors, buildKeys) =
      dataKeys.partitionMap(ExpressionSerde.toKeyProto(_, output, registry))
    val errors = fieldErrors ++ keyErrors
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      val builder = proto.JoinTable.newBuilder()
        .setVersion(TableVersion)
        .setSessionTimeZone(conf.sessionLocalTimeZone)
        .addAllOutput(fields.asJava)
        .addAllKeys(buildKeys.asJava)
      registry.expressions.iterator.flatMap(e => TimeZoneSerde.zoneId(e)).nextOption()
        .foreach(id => builder.setTimeZoneRules(TimeZoneSerde.rules(id)))
      val definition = builder.build()
      if (PlanSerde.tooDeep(definition)) {
        Left(Seq(Fallback(FallbackReason.EXPRESSION, "khoá nối lồng quá nhiều tầng")))
      } else {
        val schema = StructType(renamed.map(a => StructField(a.name, a.dataType, a.nullable)))
        Right(SerializedTable(definition.toByteArray, schema, registry.expressions))
      }
    }
  }
}
