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

import org.apache.spark.sql.execution.datasources.VariantMetadata
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._
import org.apache.spark.types.variant.VariantUtil

/** Đọc VARIANT không shred của Parquet. Dạng shred, phép trích và ép kiểu thì để Spark đọc. */
private[sql] object VariantScanSerde {

  /** STRUCT một trường của PushVariantIntoScan lấy cả VARIANT */
  private def isWrapper(struct: StructType): Boolean =
    struct.length == 1 && VariantMetadata.isVariantStruct(struct) &&
      struct.head.dataType.isInstanceOf[VariantType] &&
      VariantMetadata.fromMetadata(struct.head.metadata).path == "$"

  /** False khi kiểu chứa kiểu ghép khác VARIANT, hoặc VARIANT ở dạng engine chưa đọc */
  def readable(dataType: DataType, conf: SQLConf): Boolean = dataType match {
    // Bật binaryAsString thì Spark hiểu hai trường của VARIANT là chuỗi
    case _: VariantType => !conf.isParquetBinaryAsString
    case struct: StructType if VariantMetadata.isVariantStruct(struct) =>
      isWrapper(struct) && !conf.isParquetBinaryAsString
    case struct: StructType => struct.forall(f => readable(f.dataType, conf))
    case ArrayType(element, _) => readable(element, conf)
    case MapType(key, value, _) => readable(key, conf) && readable(value, conf)
    case other => !CompositeTypes.isComposite(other)
  }

  /**
   * Giới hạn cỡ để Rust kiểm tra như hàm dựng Variant của Spark, 0 là không kiểm tra vì Spark
   * chép thẳng byte.
   */
  private def limit: Int =
    if (SQLConf.get.getConf(SQLConf.VARIANT_ALLOW_READING_SHREDDED)) VariantUtil.SIZE_LIMIT else 0

  /** Đánh dấu trường VARIANT trong cây trường gửi cho Rust */
  def mark(field: proto.ParquetField.Builder, dataType: DataType): proto.ParquetField.Builder =
    dataType match {
      case _: VariantType => field.setVariant(true).setVariantLimit(limit)
      case struct: StructType if isWrapper(struct) =>
        // Spark chép thẳng byte khi trích đường dẫn gốc của VARIANT không shred
        val variant = field.getChildren(0).toBuilder.clearVariantLimit().build()
        field.setVariantStruct(true).setChildren(0, variant)
      case _ => field
    }
}
