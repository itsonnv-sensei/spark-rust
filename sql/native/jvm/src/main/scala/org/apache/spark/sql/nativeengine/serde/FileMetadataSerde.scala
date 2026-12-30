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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{FileSourceMetadataAttribute, GenericInternalRow}
import org.apache.spark.sql.catalyst.expressions.JoinedRow
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.{FileFormat, PartitionedFile}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.DataType

/** Cột _metadata hằng theo file được gửi cho Rust như cột phân vùng của từng file. */
private[sql] object FileMetadataSerde {

  /**
   * Chỉ nhận cột hằng có sẵn của Spark, đứng cuối đầu ra sau cột phân vùng. Cột sinh theo từng
   * dòng chỉ nhận row_index.
   */
  def supported(scan: FileSourceScanExec): Boolean = {
    val constants = scan.fileConstantMetadataColumns
    val leading = scan.output.dropRight(constants.length)
    constants.forall(a => FileFormat.BASE_METADATA_EXTRACTORS.contains(a.name)) &&
      scan.output.takeRight(constants.length).map(_.exprId) == constants.map(_.exprId) &&
      leading.length == scan.requiredSchema.length + scan.relation.partitionSchema.length &&
      !leading.exists(a => FileSourceMetadataAttribute.isValid(a.metadata) &&
        a.name != ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME)
  }

  /**
   * Giá trị phân vùng của file rồi tới các cột metadata, tính như FileScanRDD. `types` là kiểu của
   * mọi cột đó, `names` là tên các cột metadata.
   */
  def values(file: PartitionedFile, names: Seq[String], types: Array[DataType]): InternalRow = {
    if (names.isEmpty) {
      file.partitionValues
    } else {
      val metadata = FileFormat.updateMetadataInternalRow(
        new GenericInternalRow(names.length),
        names,
        file,
        FileFormat.BASE_METADATA_EXTRACTORS,
        types.takeRight(names.length).toList)
      new JoinedRow(file.partitionValues, metadata)
    }
  }
}
