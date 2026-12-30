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

import java.io.{ByteArrayOutputStream, File}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.hadoop.io.compress.{CompressionCodec, CompressionCodecFactory}

import org.apache.spark.sql.DataFrame
import org.apache.spark.util.Utils

/** Đọc và ghi TEXT, CSV, JSON nén bzip2, snappy, lz4 phải giống Spark. */
class TextCodecSuite extends NativeEngineTestBase {

  private val Codecs = Seq("bzip2", "snappy", "lz4")

  private val Schema = "id INT, s STRING"

  // Chuỗi băm khó nén nên file có nhiều khối
  private val Queries = Seq(
    "text" ->
      """select case when stt % 7 = 0 then null
        |  else concat(sha2(cast(stt as string), 512), ' đuôi') end as value
        |from nguon where stt >= 0""".stripMargin,
    "csv" ->
      """select stt as id
        |  , case when stt % 7 = 0 then null else sha2(cast(stt as string), 512) end as s
        |from nguon where stt >= 0""".stripMargin,
    "json" ->
      """select stt as id
        |  , case when stt % 7 = 0 then null else sha2(cast(stt as string), 512) end as s
        |from nguon where stt >= 0""".stripMargin)

  private def createSource(): Unit =
    createData("nguon", "select cast(id as int) as stt from range(0, 9000)", 1)

  private def select(format: String): String =
    if (format == "text") {
      "select value, length(value) from t"
    } else {
      "select id, s, length(s) from t"
    }

  /** Ghi `query` thành thư mục nén, mặc định do Spark ghi. */
  private def write(
      path: String,
      query: String,
      format: String,
      codec: String,
      engine: Boolean = false): Unit =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      spark.sql(query).write.format(format).option("compression", codec).save(path)
    }

  private def loadFile(path: String, format: String, options: (String, String)*): DataFrame = {
    val reader = spark.read.format(format).options(options.toMap)
    (if (format == "text") reader else reader.schema(Schema)).load(path)
  }

  private def withRead(path: String, format: String, options: (String, String)*)(
      f: => Unit): Unit =
    withTempView("t") {
      loadFile(path, format, options: _*).createOrReplaceTempView("t")
      f
    }

  /** Số file engine đọc và số file Spark đọc thay của câu truy vấn. */
  private def fileCounts(query: String, confs: (String, String)*): (Long, Long) = {
    val plan = checkNative(query, confs: _*)
    val scans = nativePlans(plan).collect { case e: NativeExec if e.readsParquet => e }
    (scans.map(_.metrics("nativeFiles").value).sum, scans.map(_.metrics("sparkFiles").value).sum)
  }

  private def checkEngineReads(query: String): Unit = {
    val (engine, fallback) = fileCounts(query)
    assert(engine > 0 && fallback == 0, s"$query: engine đọc $engine, Spark đọc $fallback file")
  }

  private def hadoopCodec(name: String): CompressionCodec =
    new CompressionCodecFactory(spark.sessionState.newHadoopConf()).getCodecByName(name)

  /** Nén cả mảng trong một lần ghi bằng codec của Hadoop. */
  private def compress(name: String, data: Array[Byte]): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    Utils.tryWithResource(hadoopCodec(name).createOutputStream(out))(_.write(data))
    out.toByteArray
  }

  /** Ghi mỗi mảng byte thành một file mang đuôi của codec. */
  private def withFiles(codec: String, contents: Array[Byte]*)(f: String => Unit): Unit =
    withTempPath { dir =>
      assert(dir.mkdirs())
      val suffix = hadoopCodec(codec).getDefaultExtension
      contents.zipWithIndex.foreach { case (bytes, i) =>
        Files.write(new File(dir, s"part-$i.txt$suffix").toPath, bytes)
      }
      f(dir.getCanonicalPath)
    }

  test("file nén do Spark ghi được engine đọc như Spark") {
    createSource()
    Codecs.foreach { codec =>
      Queries.foreach { case (format, query) =>
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          write(path, query, format, codec)
          withRead(path, format)(checkEngineReads(select(format)))
        }
      }
    }
  }

  test("file nén do engine ghi đọc lại đúng ở cả hai bên") {
    createSource()
    Codecs.foreach { codec =>
      Queries.foreach { case (format, query) =>
        withTempDir { root =>
          val paths = Seq(false, true).map { engine =>
            val path = new File(root, engine.toString).getCanonicalPath
            write(path, query, format, codec, engine)
            path
          }
          val contents = paths.map { path =>
            withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
              loadFile(path, format).collect().map(_.toString).sorted.toSeq
            }
          }
          assert(contents.head == contents.last, s"$codec $format")
          withRead(paths.last, format)(checkEngineReads(select(format)))
        }
      }
    }
  }

  test("file cỡ 0 byte và file nén của dữ liệu rỗng") {
    Codecs.foreach { codec =>
      withFiles(codec, Array.emptyByteArray, compress(codec, Array.emptyByteArray),
        compress(codec, "a\nb\n".getBytes(UTF_8))) { path =>
        withRead(path, "text")(checkEngineReads("select value, length(value) from t"))
      }
    }
  }

  test("dòng dài hơn một khối nén và nhiều khối con trong một khối lớn") {
    val random = new java.util.Random(7)
    val long = Array.fill(700000)(('a' + random.nextInt(26)).toChar).mkString
    val data = s"đầu\n$long\ncuối\n$long".getBytes(UTF_8)
    Codecs.foreach { codec =>
      withFiles(codec, compress(codec, data)) { path =>
        withRead(path, "text")(checkEngineReads("select value, length(value) from t"))
      }
    }
  }

  test("nhiều dòng bzip2 nối nhau trong một file") {
    val parts = Seq("a\nb\n", "c", "\nd\n").map(s => compress("bzip2", s.getBytes(UTF_8)))
    withFiles("bzip2", Array.concat(parts: _*)) { path =>
      withRead(path, "text")(checkEngineReads("select value, length(value) from t"))
      // Đọc nguyên file đi qua bộ giải liên tục của Hadoop, khác với đọc theo dòng
      withRead(path, "text", "wholetext" -> "true") {
        checkEngineReads("select value, length(value) from t")
      }
    }
  }

  test("file bzip2 bị cắt đoạn do Spark đọc") {
    createSource()
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      write(path, Queries.head._2, "text", "bzip2")
      withRead(path, "text") {
        val (_, fallback) = fileCounts("select value, length(value) from t",
          "spark.sql.files.maxPartitionBytes" -> "65536",
          "spark.sql.files.openCostInBytes" -> "0")
        assert(fallback > 1)
      }
    }
  }

  test("file cụt cho kết quả như Spark") {
    val data = (0 until 30000).map(i => s"dòng $i").mkString("\n").getBytes(UTF_8)
    Seq("snappy", "lz4").foreach { codec =>
      val packed = compress(codec, data)
      Seq(packed.length - 3, packed.length / 2, 6).foreach { length =>
        withFiles(codec, packed.take(length)) { path =>
          withRead(path, "text") {
            assert(fileCounts("select value, length(value) from t")._2 > 0)
          }
        }
      }
    }
  }

  test("khối bzip2 sai CRC cho cùng kết quả hoặc lỗi như Spark") {
    val packed = compress("bzip2", "a\nb\nc\n".getBytes(UTF_8))
    // Byte 10 nằm trong CRC của khối đầu
    packed(10) = (packed(10) ^ 1).toByte
    withFiles("bzip2", packed) { path =>
      withRead(path, "text") {
        compare("select value, length(value) from t", Nil)
      }
    }
  }

  test("CSV và JSON nén có bộ lọc đẩy xuống") {
    val json = (0 until 30000).map(i => s"""{"id":$i,"s":"s$i"}""").mkString("", "\n", "\n")
    val csv = (0 until 30000).map(i => s"$i,s$i").mkString("", "\n", "\n")
    // Dòng khó nằm cuối file nên chỉ gặp sau nhiều batch
    val cases = Seq(
      ("json", json, Array[Byte](-1, '\n')),
      ("csv", csv, "1,\"mở\n".getBytes(UTF_8)))
    val query = "select id, s from t where id > 29990 or id < 3"
    Codecs.foreach { codec =>
      cases.foreach { case (format, good, bad) =>
        withFiles(codec, compress(codec, good.getBytes(UTF_8))) { path =>
          withRead(path, format)(checkEngineReads(query))
        }
        withFiles(codec, compress(codec, good.getBytes(UTF_8) ++ bad)) { path =>
          withRead(path, format)(assert(fileCounts(query)._2 > 0))
        }
      }
    }
  }

  test("multiLine và wholetext với file nén") {
    val json = "{\n  \"id\": 1,\n  \"s\": \"a\"\n}\n".getBytes(UTF_8)
    val csv = "1,\"a\nb\"\n2,c\n".getBytes(UTF_8)
    Codecs.foreach { codec =>
      withFiles(codec, compress(codec, json)) { path =>
        withRead(path, "json", "multiLine" -> "true") {
          checkEngineReads("select id, s, length(s) from t")
        }
      }
      withFiles(codec, compress(codec, csv)) { path =>
        withRead(path, "csv", "multiLine" -> "true") {
          checkEngineReads("select id, s, length(s) from t")
        }
        withRead(path, "text", "wholetext" -> "true") {
          checkEngineReads("select value, length(value) from t")
        }
      }
    }
  }

  test("vùng đệm codec nhỏ hơn mặc định thì Spark đọc") {
    Seq("snappy", "lz4").foreach { codec =>
      withFiles(codec, compress(codec, "a\nb\n".getBytes(UTF_8))) { path =>
        withRead(path, "text") {
          val (engine, fallback) = fileCounts("select value, length(value) from t",
            s"io.compression.codec.$codec.buffersize" -> "65536")
          assert(engine == 0 && fallback > 0)
        }
      }
    }
  }
}
