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

import org.apache.spark.SparkException
import org.apache.spark.internal.io.FileNameSpec
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.execution.datasources.{BucketingUtils, WriteJobDescription}
import org.apache.spark.sql.nativeengine.{Fallback, proto}
import org.apache.spark.sql.types.IntegerType

/**
 * Ghi có bucket: Rust tính mã bucket thành một cột rồi coi nó như cột partition cuối.
 * Đổi partition hoặc bucket thì mở file mới như Spark.
 */
private[sql] object BucketSerde {

  /** Cột mã bucket đứng sau các cột partition ở đầu ra của toán tử ghi. */
  def column(description: WriteJobDescription): Option[Attribute] =
    description.bucketSpec.map(_ => AttributeReference("bucket", IntegerType)())

  /** False khi Rust chưa tính được biểu thức bucket, ví dụ HiveHash hay kiểu chưa hỗ trợ. */
  def supported(description: WriteJobDescription): Boolean =
    projection(description).forall(_.isRight)

  /** Mọi cột đầu vào rồi tới mã bucket, gắn theo allColumns như Spark. */
  private def projection(
      description: WriteJobDescription): Option[Either[Fallback, Seq[proto.Expression]]] =
    description.bucketSpec.map { spec =>
      val input = description.allColumns
      val registry = new ExpressionRegistry
      val (errors, expressions) = (input :+ spec.bucketIdExpression)
        .partitionMap(ExpressionSerde.toProto(_, input, registry))
      errors.headOption.toLeft(expressions)
    }

  /** Đặt Project tính mã bucket lên lá, không có bucket thì giữ nguyên lá. */
  def addColumn(
      leaf: proto.Operator.Builder,
      description: WriteJobDescription): proto.Operator = {
    val source = leaf.build()
    projection(description) match {
      case None => source
      case Some(Right(expressions)) =>
        val field = proto.Field.newBuilder()
          .setName("bucket")
          .setType(expressions.last.getType)
          .setNullable(true)
        proto.Operator.newBuilder()
          .addChildren(source)
          .addAllOutput(source.getOutputList)
          .addOutput(field)
          .setProject(proto.Project.newBuilder().addAllExpressions(expressions.asJava))
          .build()
      case Some(Left(fallback)) =>
        throw SparkException.internalError(s"Không đổi được biểu thức bucket: $fallback")
    }
  }

  /** Tên file như BaseDynamicPartitionDataWriter.renewCurrentWriter. */
  def fileName(
      description: WriteJobDescription,
      bucket: Option[Int],
      suffix: String): FileNameSpec = {
    val prefix = bucket
      .flatMap(id => description.bucketSpec.map(_.bucketFileNamePrefix(id)))
      .getOrElse("")
    FileNameSpec(prefix, bucket.map(BucketingUtils.bucketIdToString).getOrElse("") + suffix)
  }
}
