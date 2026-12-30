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
import scala.util.Try

import org.apache.hadoop.conf.Configuration

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._

/** Bloom filter, cấu hình riêng từng cột và field ID của một job ghi Parquet. */
private[serde] object ParquetWriteOptions {

  // Khoá và giá trị mặc định của parquet-java
  private val Dictionary = "parquet.enable.dictionary"
  private val BloomEnabled = "parquet.bloom.filter.enabled"
  private val BloomNdv = "parquet.bloom.filter.expected.ndv"
  private val BloomFpp = "parquet.bloom.filter.fpp"
  private val BloomMaxBytes = "parquet.bloom.filter.max.bytes"
  private val BloomAdaptive = "parquet.bloom.filter.adaptive.enabled"
  private val Statistics = "parquet.column.statistics.enabled"
  private val DefaultMaxBytes = 1L << 20

  /** Khoá đầu tiên mà Rust chưa làm giống parquet-java. */
  def unsupportedKey(hadoop: Configuration): Option[String] = {
    val all = keys(hadoop)
    val enabled = columnValues(hadoop, all, BloomEnabled)
    val bloom = hadoop.getBoolean(BloomEnabled, false) ||
      enabled.values.exists(_.equalsIgnoreCase("true")) ||
      columnValues(hadoop, all, BloomNdv).nonEmpty
    val found = all.find {
      case Statistics => "false".equalsIgnoreCase(hadoop.getTrimmed(Statistics))
      // Không chắc parquet-java bỏ qua hai khoá này khi thiếu tên cột
      case BloomNdv | BloomFpp => bloom
      case BloomAdaptive => bloom && hadoop.getBoolean(BloomAdaptive, false)
      case key if key.contains("#") => !columnSupported(hadoop, key, enabled)
      case _ => false
    }
    found.orElse {
      val maxBytes = Try(hadoop.getLong(BloomMaxBytes, DefaultMaxBytes)).toOption
      if (bloom && !maxBytes.exists(powerOfTwo)) Some(BloomMaxBytes) else None
    }
  }

  /** Chép bloom filter và cấu hình riêng từng cột vào yêu cầu ghi. */
  def addTo(write: proto.ParquetWrite.Builder, hadoop: Configuration): Unit = {
    val all = keys(hadoop)
    val dictionary = columnValues(hadoop, all, Dictionary)
    val enabled = columnValues(hadoop, all, BloomEnabled)
    val ndvs = columnValues(hadoop, all, BloomNdv)
    val fpps = columnValues(hadoop, all, BloomFpp)
    write.setBloomFilter(hadoop.getBoolean(BloomEnabled, false))
    write.setBloomMaxBytes(hadoop.getLong(BloomMaxBytes, DefaultMaxBytes))
    val columns = dictionary.keySet ++ enabled.keySet ++ ndvs.keySet ++ fpps.keySet
    columns.toSeq.sorted.foreach { column =>
      val setting = proto.ParquetColumnSetting.newBuilder().setPath(column)
      dictionary.get(column).foreach(value => setting.setDictionary(value.toBoolean))
      // Khai ndv cũng là bật bloom filter, như ParquetProperties.withBloomFilterNDV
      enabled.get(column).map(_.toBoolean)
        .orElse(ndvs.get(column).map(_ => true))
        .foreach(value => setting.setBloomFilter(value))
      ndvs.get(column).foreach(value => setting.setBloomNdv(value.toLong))
      fpps.get(column).foreach(value => setting.setBloomFpp(value.toDouble))
      write.addColumnSettings(setting)
    }
  }

  /** Field ID theo đường dẫn cột. None khi có ID không phải số nguyên 32 bit. */
  def fieldIds(columns: Seq[Attribute]): Option[Seq[proto.ParquetFieldId]] = {
    val fields = columns.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata))
    Try(structIds(fields, Nil)).toOption
  }

  private def structIds(fields: Seq[StructField], path: Seq[Int]): Seq[proto.ParquetFieldId] =
    fields.zipWithIndex.flatMap { case (field, index) =>
      val at = path :+ index
      val own = if (ParquetUtils.hasFieldId(field)) {
        Seq(proto.ParquetFieldId.newBuilder()
          .addAllPath(at.map(Int.box).asJava)
          .setId(ParquetUtils.getFieldId(field))
          .build())
      } else {
        Nil
      }
      own ++ nestedIds(field.dataType, at)
    }

  /** Phần tử ARRAY, khoá và giá trị MAP không có ID riêng. */
  private def nestedIds(dataType: DataType, path: Seq[Int]): Seq[proto.ParquetFieldId] =
    dataType match {
      case struct: StructType => structIds(struct.fields.toSeq, path)
      case ArrayType(element, _) => nestedIds(element, path :+ 0)
      case MapType(key, value, _) =>
        nestedIds(key, path :+ 0) ++ nestedIds(value, path :+ 1)
      case _ => Nil
    }

  private def keys(hadoop: Configuration): Seq[String] =
    hadoop.iterator().asScala.map(_.getKey).filter(_.startsWith("parquet.")).toSeq.sorted

  /** Giá trị của các khoá dạng key#column, theo ColumnConfigParser. */
  private def columnValues(
      hadoop: Configuration,
      keys: Seq[String],
      root: String): Map[String, String] =
    keys.filter(_.startsWith(s"$root#"))
      .map(key => key.substring(root.length + 1) -> hadoop.getTrimmed(key, ""))
      .toMap

  /** Cấu hình riêng một cột mà Rust hiểu đúng như parquet-java. */
  private def columnSupported(
      hadoop: Configuration,
      key: String,
      enabled: Map[String, String]): Boolean = {
    val (root, column) = key.splitAt(key.indexOf('#'))
    val value = hadoop.getTrimmed(key, "")
    root match {
      case Dictionary | BloomEnabled =>
        value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false")
      // Tắt bloom filter mà vẫn khai ndv thì kết quả phụ thuộc thứ tự đọc cấu hình
      case BloomNdv =>
        Try(value.toLong).toOption.exists(_ > 0) &&
          !enabled.get(column.drop(1)).exists(_.equalsIgnoreCase("false"))
      case BloomFpp => Try(value.toDouble).toOption.exists(p => p > 0 && p < 1)
      case _ => false
    }
  }

  /** Cỡ bitset hợp lệ của BlockSplitBloomFilter. */
  private def powerOfTwo(bytes: Long): Boolean =
    bytes >= 32 && bytes <= (128L << 20) && (bytes & (bytes - 1)) == 0
}
