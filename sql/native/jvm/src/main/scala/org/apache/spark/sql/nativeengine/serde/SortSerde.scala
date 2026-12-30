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

import com.google.protobuf.Message

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression, ExprId, ExprUtils}
import org.apache.spark.sql.catalyst.expressions.{KnownFloatingPointNormalized, NullsFirst}
import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.catalyst.expressions.codegen.LazilyGeneratedOrdering
import org.apache.spark.sql.catalyst.optimizer.{NormalizeFloatingNumbers, NormalizeNaNAndZero}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{GlobalLimitExec, LocalLimitExec, ProjectExec, SortExec}
import org.apache.spark.sql.execution.{SortPrefixUtils, SparkPlan, TakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.UnaryExecNode
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeSpillFiles, proto}
import org.apache.spark.util.collection.Utils

/**
 * Giữ `limit` dòng đầu của mỗi partition. Là lớp riêng để `limit` còn trong dạng chuẩn, tránh
 * dùng nhầm exchange.
 */
private[sql] case class NativeTopKExec(
    limit: Int,
    sortOrder: Seq[SortOrder],
    child: SparkPlan,
    merged: Boolean = false)
  extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output

  // Bản cục bộ đọc từng file Parquet nên không khai thứ tự. Bản gộp đọc shuffle nên khai được
  override def outputOrdering: Seq[SortOrder] = if (merged) sortOrder else Nil

  override def outputPartitioning: Partitioning = child.outputPartitioning

  // Chỉ chạy khi luật thay toán tử không đưa được sang Rust
  override protected def doExecute(): RDD[InternalRow] = {
    val ordering = new LazilyGeneratedOrdering(sortOrder, child.output)
    val rows = limit
    child.execute().mapPartitionsInternal { iter =>
      Utils.takeOrdered(iter.map(_.copy()), rows)(ordering)
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): NativeTopKExec =
    copy(child = newChild)
}

/** Đổi Sort và Limit của Spark sang protobuf. */
private[sql] object SortSerde {

  /** Điền phần riêng của toán tử vào `builder`, trả về lý do nếu phải để Spark chạy. */
  def fill(
      plan: SparkPlan,
      builder: proto.Operator.Builder,
      registry: ExpressionRegistry): Seq[Fallback] = plan match {
    case sort: SortExec =>
      // Khoá sau chỉ tính khi các khoá trước bằng nhau, engine hoãn được lỗi của khoá tự tính
      val strict = sort.sortOrder.drop(1)
        .filterNot(order => canDefer(order.child, sort.child.output, registry))
      sortNode(sort.sortOrder, sort.child.output, None, strict, registry,
        builder, swapNulls = usesRadixSort(sort))
    case topK: NativeTopKExec =>
      // Spark chỉ tính khoá khi so sánh nên không khoá nào được phép lỗi
      sortNode(
        topK.sortOrder, topK.child.output, Some(topK.limit), topK.sortOrder, registry, builder)
    case LocalLimitExec(limit, _) =>
      limitNode(0, Some(limit), builder)
    case GlobalLimitExec(limit, _, offset) =>
      // limit của Spark tính cả phần bị bỏ, âm là không giới hạn
      val rows = if (limit >= 0) Some(math.max(limit - offset, 0)) else None
      limitNode(offset, rows, builder)
    case other => Seq(Fallback(FallbackReason.OPERATOR, other.nodeName))
  }

  /**
   * Top K đặt trên `child`, None khi nên giữ nguyên. Spark và engine chọn dòng trùng khoá khác
   * nhau nên chỉ nhận khi không phân biệt được.
   */
  def topK(plan: TakeOrderedAndProjectExec, child: SparkPlan): Option[NativeTopKExec] = {
    val sorted = SortOrder.orderingSatisfies(child.outputOrdering, plan.sortOrder)
    def exact(a: Attribute): Boolean =
      // Số thực có -0.0 và NaN bằng nhau nhưng khác bit
      !NormalizeFloatingNumbers.needNormalize(a.dataType) &&
        // Chuỗi bằng nhau theo collation vẫn có thể khác byte
        !CollationSerde.unstable(a.dataType) &&
        plan.sortOrder.exists(_.child.semanticEquals(a))
    val computed = child match {
      case project: ProjectExec =>
        project.projectList.collect { case a: Alias => a.exprId -> a.child }.toMap
      case _ => Map.empty[ExprId, Expression]
    }
    // Cột tính hết từ khoá thì dòng trùng khoá cũng cho cùng giá trị
    def tiesAreIdentical = plan.projectList.flatMap(_.references).forall { a =>
      exact(a) ||
        computed.get(a.exprId).exists(e => e.deterministic && e.references.forall(exact))
    }
    // Không có dòng trùng khoá thì mọi thuật toán chọn cùng một tập dòng
    if (sorted || !(tiesAreIdentical || SourceSerde.hasNoTies(child, plan.sortOrder))) {
      None
    } else {
      Some(NativeTopKExec(plan.limit, plan.sortOrder, child))
    }
  }

  /**
   * Radix sort của Spark đổi chỗ các dòng null, nên thứ tự dòng trùng khoá khác thứ tự đến. first,
   * last và row_number thấy được điều đó.
   */
  private def usesRadixSort(sort: SortExec): Boolean =
    sort.conf.enableRadixSort && sort.sortOrder.length == 1 &&
      SortPrefixUtils.canSortFullyWithPrefix(sort.sortOrder.head)

  /** Khoá không tất định hoặc phải gọi ngược JVM thì không hoãn lỗi được. */
  private def canDefer(
      key: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Boolean =
    key.deterministic && {
      val scratch = new ExpressionRegistry(registry.subqueryValue, hosts = false)
      CollationKeySerde.toKeyProto(key, input, scratch).exists(!callsHost(_))
    }

  private def callsHost(message: Message): Boolean = message match {
    case e: proto.Expression if e.hasHostCall => true
    case _ => message.getAllFields.values.asScala.exists {
      case child: Message => callsHost(child)
      case list: java.util.List[_] => list.asScala.exists {
        case child: Message => callsHost(child)
        case _ => false
      }
      case _ => false
    }
  }

  /** Chuẩn hoá số thực không bao giờ lỗi, nhưng Spark không khai điều đó. */
  private def neverRaises(key: Expression): Boolean = {
    val plain = key.transform {
      case Alias(child, _) => child
      case KnownFloatingPointNormalized(NormalizeNaNAndZero(child)) => child
    }
    ExprUtils.canEvaluateUnconditionally(plain)
  }

  private def sortNode(
      sortOrder: Seq[SortOrder],
      input: Seq[Attribute],
      rows: Option[Int],
      mustNotRaise: Seq[SortOrder],
      registry: ExpressionRegistry,
      builder: proto.Operator.Builder,
      swapNulls: Boolean = false): Seq[Fallback] = {
    val (errors, keys) = sortOrder.partitionMap { order =>
      CollationKeySerde.toKeyProto(order.child, input, registry).map { expression =>
        proto.SortKey.newBuilder()
          .setExpression(expression)
          .setDescending(!order.isAscending)
          .setNullsFirst(order.nullOrdering == NullsFirst)
          .build()
      }
    }
    val lazyErrors =
      if (mustNotRaise.forall(o => neverRaises(o.child))) {
        Nil
      } else {
        Seq(Fallback(FallbackReason.EXPRESSION, "khoá sắp xếp có thể lỗi"))
      }
    // Sắp xếp có thể đổ đĩa mà file tạm của engine không được mã hoá
    val encryptionErrors =
      if (NativeSpillFiles.encryptionEnabled) {
        Seq(Fallback(FallbackReason.OPERATOR, "sắp xếp khi bật mã hoá đĩa"))
      } else {
        Nil
      }
    val sort = proto.Sort.newBuilder().addAllKeys(keys.asJava).setSwapNulls(swapNulls)
    rows.foreach(n => sort.setRows(n.toLong))
    builder.setSort(sort)
    errors ++ lazyErrors ++ encryptionErrors
  }

  private def limitNode(
      offset: Int,
      rows: Option[Int],
      builder: proto.Operator.Builder): Seq[Fallback] = {
    val limit = proto.Limit.newBuilder().setOffset(offset.toLong)
    rows.foreach(n => limit.setRows(n.toLong))
    builder.setLimit(limit)
    Nil
  }
}
