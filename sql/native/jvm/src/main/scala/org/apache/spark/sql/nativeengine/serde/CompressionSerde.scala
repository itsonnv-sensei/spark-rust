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

import java.util.Locale

import org.apache.hadoop.conf.Configurable
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.compress.{BZip2Codec, CompressionCodec, CompressionCodecFactory}
import org.apache.hadoop.io.compress.{DefaultCodec, DeflateCodec, GzipCodec, Lz4Codec}
import org.apache.hadoop.io.compress.{SnappyCodec, ZStandardCodec}

/** Kiểu nén cả file theo đuôi tên, cùng số với `scan/decompress.rs`. */
private[sql] object CompressionSerde {

  val Plain = 0
  private val Gzip = 1
  private val Zlib = 2
  private val Zstd = 3
  val Bzip2 = 4
  private val Snappy = 5
  private val Lz4 = 6
  // Vùng đệm mặc định của SnappyCodec và Lz4Codec, engine không nhận khối lớn hơn
  private val BlockBuffer = 256 * 1024

  // Spark còn giải nén hai đuôi này tuỳ cấu hình, xem HadoopCodecStreams
  private val SparkOnlyExtensions = Seq(".gzip", ".zstd")

  /** None khi codec của file phải để Spark đọc. */
  def kind(codecs: CompressionCodecFactory, path: Path): Option[Int] =
    Option(codecs.getCodec(path)) match {
      case None =>
        val name = path.getName.toLowerCase(Locale.ROOT)
        if (SparkOnlyExtensions.exists(name.endsWith)) None else Some(Plain)
      case Some(codec) =>
        // So đúng lớp vì codec con có thể đọc khác
        val actual: Class[_] = codec.getClass
        if (actual == classOf[GzipCodec]) {
          Some(Gzip)
        } else if (actual == classOf[DefaultCodec] || actual == classOf[DeflateCodec]) {
          Some(Zlib)
        } else if (actual == classOf[ZStandardCodec]) {
          Some(Zstd)
        } else if (actual == classOf[BZip2Codec]) {
          Some(Bzip2)
        } else if (actual == classOf[SnappyCodec] && bufferFits(codec, "snappy")) {
          Some(Snappy)
        } else if (actual == classOf[Lz4Codec] && bufferFits(codec, "lz4")) {
          Some(Lz4)
        } else {
          None
        }
    }

  /** Vùng đệm đọc nhỏ hơn mặc định thì Spark có thể báo lỗi ở khối mà engine đọc được. */
  private def bufferFits(codec: CompressionCodec, name: String): Boolean = codec match {
    case configurable: Configurable =>
      configurable.getConf.getInt(s"io.compression.codec.$name.buffersize", BlockBuffer) >=
        BlockBuffer
    case _ => false
  }
}
