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

package org.apache.spark.sql.nativeengine

import java.io.{File, RandomAccessFile}
import java.nio.ByteBuffer

import org.apache.avro.Schema
import org.apache.avro.file.{CodecFactory, DataFileWriter}
import org.apache.avro.generic.{GenericData, GenericDatumWriter, GenericRecord}

/** So kết quả đọc Avro của engine với Spark. */
class AvroScanSuite extends NativeEngineTestBase {

  // Tên ngắn avro nằm ở gói spark-avro, nên dùng thẳng lớp định dạng của sql/core
  private val Format = "org.apache.spark.sql.avro.AvroFileFormat"

  private val data =
    """select id
      |  , if(id % 11 = 0, null, id % 2 = 0) as b
      |  , if(id % 5 = 0, null, cast(id as int)) as i
      |  , id * 1000000007 as l
      |  , case id % 4 when 0 then float('NaN') when 1 then float('-0.0')
      |      else cast(id / 3 as float) end as f
      |  , case id % 4 when 0 then double('NaN') when 1 then double('-0.0') else id / 7 end as d
      |  , if(id % 7 = 0, null, concat('tu', id % 13)) as str
      |  , cast(concat('b', id) as binary) as bin
      |  , cast(id - 500 as decimal(9, 2)) as d1
      |  , cast((id - 500) * 123456789.0123 as decimal(38, 10)) as d2
      |  , date_add(date'2020-01-01', cast(id as int)) as dt
      |  , timestamp'2020-03-07 23:59:59.123456' + make_dt_interval(0, cast(id as int)) as ts
      |  , timestamp_ntz'2020-03-07 23:59:59.000001' + make_dt_interval(0, cast(id as int)) as ntz
      |  , make_ym_interval(0, cast(id as int)) as ym
      |  , make_dt_interval(cast(id as int)) as days
      |  , if(id % 9 = 0, null, array(id, null, id + 1)) as arr
      |  , map_from_arrays(
      |      transform(sequence(0, cast(id % 20 as int)), x -> concat('é', x * 7 % 23)),
      |      transform(sequence(0, cast(id % 20 as int)), x -> if(x = 3, null, x + id))) as m
      |  , if(id % 6 = 0, null
      |      , named_struct('x', id, 'y', array(map('k', timestamp'2021-06-01 00:00:00')))) as st
      |from range(3000)""".stripMargin

  private def register(path: String, schema: Option[String] = None,
      options: Map[String, String] = Map.empty): Unit = {
    val reader = spark.read.format(Format).options(options)
    schema.map(reader.schema(_)).getOrElse(reader).load(path).createOrReplaceTempView("t")
  }

  /** Ghi bằng Spark rồi đặt tên view `t`, đọc lại theo `schema` nếu có. */
  private def withAvro(
      query: String,
      schema: Option[String] = None,
      options: Map[String, String] = Map.empty)(body: => Unit): Unit = withTempPath { path =>
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql(query).coalesce(1).write.format(Format).options(options)
        .save(path.getCanonicalPath)
    }
    register(path.getCanonicalPath, schema)
    body
  }

  private def fileCount(query: String, metric: String, confs: (String, String)*): Long =
    nativePlans(checkNative(query, confs: _*))
      .flatMap(_.metrics.get(metric)).map(_.value).sum

  /** Engine phải tự đọc, không file nào chuyển cho Spark. */
  private def checkEngineReads(query: String, confs: (String, String)*): Unit = {
    assert(fileCount(query, "sparkFiles", confs: _*) == 0, query)
    assert(fileCount(query, "nativeFiles", confs: _*) > 0, query)
  }

  /** Engine nhận bảng nhưng từ chối file lúc mở, Spark đọc file. */
  private def checkSparkReads(query: String): Unit =
    assert(fileCount(query, "sparkFiles") > 0, query)

  test("mọi kiểu với các cách nén") {
    Seq("uncompressed", "snappy", "deflate", "zstandard").foreach { codec =>
      withAvro(data, options = Map("compression" -> codec)) {
        checkEngineReads("select *, 1 as them from t")
        checkEngineReads("select str, m, st from t where i > 100")
        checkEngineReads("select count(*) from t")
      }
    }
  }

  test("codec bzip2 thì Spark đọc") {
    withAvro("select id from range(100)", options = Map("compression" -> "bzip2")) {
      checkSparkReads("select id + 1 from t")
    }
  }

  test("nhiều khối và cắt file") {
    withAvro(data, options = Map("compression" -> "snappy")) {
      Seq("4097", "20000", "70000").foreach { bytes =>
        checkEngineReads("select *, 1 as them from t",
          "spark.sql.files.maxPartitionBytes" -> bytes,
          "spark.sql.files.openCostInBytes" -> "0")
      }
    }
  }

  test("cột thiếu, chọn ít cột và đổi hoa thường") {
    val query = "select id as Ab, named_struct('X', id, 'w', 'a') as st from range(100)"
    withAvro(query, Some("aB bigint, moi string, ST struct<x: bigint, z: int>")) {
      checkEngineReads("select *, 1 as them from t")
      checkEngineReads("select moi from t")
    }
  }

  test("cột phân vùng") {
    withTempPath { path =>
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql("select id, id % 3 as p from range(100)")
          .write.format(Format).partitionBy("p").save(path.getCanonicalPath)
      }
      register(path.getCanonicalPath)
      checkEngineReads("select *, 1 as them from t")
    }
  }

  test("nới kiểu int sang bigint và double") {
    withAvro("select cast(id as int) as a, cast(id as int) as b from range(100)",
        Some("a bigint, b double")) {
      checkEngineReads("select a, b from t")
    }
  }

  test("ngày theo lịch cũ do engine đọc") {
    withSQLConf("spark.sql.avro.datetimeRebaseModeInWrite" -> "LEGACY") {
      withAvro("select date'1000-01-01' as d, id from range(10)") {
        checkEngineReads("select d from t")
        checkEngineReads("select id from t")
      }
    }
  }

  private val librarySchema = new Schema.Parser().parse(
    """{"type": "record", "name": "R", "namespace": "a.b", "fields": [
      |  {"name": "il", "type": ["int", "long"]},
      |  {"name": "fd", "type": ["double", "null", "float"]},
      |  {"name": "u", "type": ["int", "null", "string"]},
      |  {"name": "n", "type": ["string", "null"]},
      |  {"name": "e", "type": {"type": "enum", "name": "E", "symbols": ["A", "B"]}},
      |  {"name": "fx", "type": {"type": "fixed", "name": "F", "size": 3}},
      |  {"name": "again", "type": "F"},
      |  {"name": "dec", "type": {"type": "bytes", "logicalType": "decimal",
      |    "precision": 10, "scale": 2}},
      |  {"name": "millis", "type": {"type": "long", "logicalType": "timestamp-millis"}},
      |  {"name": "plain", "type": "long"},
      |  {"name": "skipped", "type": {"type": "map", "values": {"type": "array",
      |    "items": "E"}}}
      |]}""".stripMargin)

  /** File do thư viện Avro Java ghi, có union và enum mà Spark không tự ghi. */
  private def writeLibraryFile(file: File, codec: CodecFactory): Unit = {
    val writer = new DataFileWriter[GenericRecord](
      new GenericDatumWriter[GenericRecord](librarySchema))
    writer.setCodec(codec)
    writer.setSyncInterval(64)
    writer.create(librarySchema, file)
    val enumType = librarySchema.getField("e").schema()
    val fixedType = librarySchema.getField("fx").schema()
    (0 until 500).foreach { i =>
      val record = new GenericData.Record(librarySchema)
      record.put("il", if (i % 2 == 0) Int.box(i) else Long.box(i * 10000000000L))
      record.put("fd", i % 3 match {
        case 0 => Double.box(i / 7.0)
        case 1 => null
        case _ => Float.box(i / 7.0f)
      })
      record.put("u", i % 3 match {
        case 0 => Int.box(i)
        case 1 => null
        case _ => s"s$i"
      })
      record.put("n", if (i % 4 == 0) null else s"n$i")
      record.put("e", new GenericData.EnumSymbol(enumType, if (i % 2 == 0) "A" else "B"))
      val fixed = new GenericData.Fixed(fixedType, Array[Byte](i.toByte, 0, -1))
      record.put("fx", fixed)
      record.put("again", fixed)
      record.put("dec", ByteBuffer.wrap(BigInt(i * 12345 - 1000000).toByteArray))
      record.put("millis", Long.box(1600000000000L + i))
      record.put("plain", Long.box(1600000000000L + i))
      val map = new java.util.HashMap[String, java.util.List[GenericData.EnumSymbol]]()
      map.put("k", java.util.List.of(new GenericData.EnumSymbol(enumType, "B")))
      record.put("skipped", map)
      writer.append(record)
    }
    writer.close()
  }

  test("file do thư viện Avro Java ghi") {
    Seq(CodecFactory.nullCodec(), CodecFactory.deflateCodec(6), CodecFactory.zstandardCodec(3))
      .foreach { codec =>
        withTempDir { dir =>
          writeLibraryFile(new File(dir, "part.avro"), codec)
          register(dir.getCanonicalPath)
          // File không ghi phiên bản Spark nên lịch theo cấu hình
          val corrected = "spark.sql.avro.datetimeRebaseModeInRead" -> "CORRECTED"
          checkEngineReads("select il, fd, u, n, e, fx, again, dec, millis, plain from t",
            corrected)
          checkEngineReads("select e from t", "spark.sql.files.maxPartitionBytes" -> "500",
            "spark.sql.files.openCostInBytes" -> "0")
          // LONG không có loại logic đọc thành TIMESTAMP theo mili giây
          register(dir.getCanonicalPath, Some("plain timestamp, millis bigint"))
          checkEngineReads("select plain, millis from t", corrected)
        }
      }
  }

  test("ignoreExtension tắt thì file không có đuôi avro bị bỏ qua") {
    withTempDir { dir =>
      writeLibraryFile(new File(dir, "a.avro"), CodecFactory.nullCodec())
      writeLibraryFile(new File(dir, "b.data"), CodecFactory.nullCodec())
      register(dir.getCanonicalPath, options = Map("ignoreExtension" -> "false"))
      checkEngineReads("select e, plain from t", "spark.sql.adaptive.enabled" -> "false")
    }
  }

  test("sai sync marker thì lỗi đọc file") {
    withTempDir { dir =>
      val file = new File(dir, "a.avro")
      writeLibraryFile(file, CodecFactory.nullCodec())
      val raw = new RandomAccessFile(file, "rw")
      try {
        raw.seek(raw.length() - 1)
        val last = raw.read()
        raw.seek(raw.length() - 1)
        raw.write(last ^ 1)
      } finally {
        raw.close()
      }
      register(dir.getCanonicalPath, Some("plain bigint"))
      checkNativeFails("select plain + 1 from t", "FAILED_READ_FILE",
        "spark.sql.adaptive.enabled" -> "false")
    }
  }

  test("tắt cấu hình thì Spark đọc cả bảng") {
    withAvro("select id from range(10)") {
      withSQLConf("spark.sql.nativeEngine.avro.enabled" -> "false") {
        checkFallback("select id from t", FallbackReason.FILE_SCAN)
      }
    }
  }
}
