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

import org.apache.spark.sql.catalyst.expressions.{Alias, NamedExpression}
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharReadNormalization}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.execution.{FileSourceScanExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason}

/** Đệm CHAR mà scan của Spark tự làm khi bật spark.sql.charVarchar.readSideInScan.enabled. */
private[sql] object CharScanSerde {

  /** Lý do Spark phải đọc bảng, None khi không phải đệm gì hoặc engine đệm được. */
  def unsupportedReason(scan: FileSourceScanExec): Option[Fallback] =
    scan.normalization.flatMap { normalization =>
      // Chế độ kiểm tra có thể báo lỗi, và Spark không kiểm dòng đã bị bộ lọc loại
      if (normalization.mode != CharVarcharReadMode.Padding) {
        Some(Fallback(FallbackReason.FILE_SCAN, "kiểm tra độ dài CHAR, VARCHAR lúc đọc"))
      } else if (!normalization.isTopLevel) {
        Some(Fallback(FallbackReason.FILE_SCAN, "đệm CHAR lồng trong kiểu phức hợp lúc đọc"))
      } else {
        val registry = new ExpressionRegistry
        padded(scan, normalization).iterator
          .map(ExpressionSerde.toProto(_, scan.output, registry))
          .collectFirst { case scala.util.Left(reason) => reason }
      }
    }

  /** Đặt phép đệm ngay trên lá đọc file, nên dòng do Rust hay Spark đọc đều đi qua. */
  def withPadding(plans: Seq[SparkPlan], scan: FileSourceScanExec): Seq[SparkPlan] =
    scan.normalization.fold(plans)(n => plans :+ ProjectExec(padded(scan, n), scan))

  /** Cột ra của scan, cột CHAR được bọc phép đệm mà vẫn giữ mã thuộc tính cũ. */
  private def padded(
      scan: FileSourceScanExec,
      normalization: CharVarcharReadNormalization): Seq[NamedExpression] = {
    val rawTypes = normalization.columns.map(c => c.ordinal -> c.rawType).toMap
    scan.output.zipWithIndex.map { case (attr, ordinal) =>
      rawTypes.get(ordinal).fold[NamedExpression](attr) { rawType =>
        val value = CharVarcharUtils.addPaddingForScan(attr, rawType, normalization.mode,
          CharVarcharUtils.hasCharVarchar(attr.dataType), normalization.trustNestedNotNull)
        Alias(value, attr.name)(exprId = attr.exprId, qualifier = attr.qualifier)
      }
    }
  }
}
