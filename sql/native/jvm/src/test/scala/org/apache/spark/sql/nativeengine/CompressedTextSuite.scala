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

import java.io.{File, FileOutputStream, OutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.zip.{DeflaterOutputStream, GZIPOutputStream}

import com.github.luben.zstd.ZstdOutputStream

/** File TEXT, JSON, CSV nén cả file do engine giải nén phải cho kết quả như Spark. */
class CompressedTextSuite extends NativeEngineTestBase {

  private type Codec = OutputStream => OutputStream

  private val gzip: Codec = out => new GZIPOutputStream(out)
  private val zlib: Codec = out => new DeflaterOutputStream(out)
  private val zstd: Codec = out => new ZstdOutputStream(out)

  private val codecs = Seq(("gz", gzip), ("deflate", zlib), ("zst", zstd))

  /** Mỗi file là các đoạn nén riêng nối liền nhau. */
  private def withFiles(extension: String, codec: Codec, files: Seq[Seq[String]])(
      f: String => Unit): Unit =
    withTempPath { dir =>
      assert(dir.mkdirs())
      files.zipWithIndex.foreach { case (parts, i) =>
        val file = new File(dir, s"part-$i.$extension")
        parts.foreach { part =>
          val out = codec(new FileOutputStream(file, true))
          try out.write(part.getBytes(UTF_8)) finally out.close()
        }
      }
      f(dir.getCanonicalPath)
    }

  private def metric(query: String, name: String): Long = {
    val plan = checkNative(query)
    nativePlans(plan).collect {
      case e: NativeExec if e.readsParquet => e.metrics(name).value
    }.sum
  }

  /** Engine đọc trọn mọi file, không phần nào nhờ Spark. */
  private def checkRead(query: String): Unit = {
    val plan = checkNative(query)
    val scans = nativePlans(plan).collect { case e: NativeExec if e.readsParquet => e }
    assert(scans.map(_.metrics("nativeFiles").value).sum > 0, query)
    assert(scans.map(_.metrics("sparkFiles").value).sum == 0, query)
  }

  private val text = (0 until 5000).map(i => s"dòng $i " + "x" * (i % 80)).mkString("\n")

  test("TEXT nén gzip, deflate và zstd") {
    codecs.foreach { case (extension, codec) =>
      withFiles(s"txt.$extension", codec, Seq(Seq(text), Seq("a\r\nb\rc\n\nd"), Seq(""))) { path =>
        withTempView("t") {
          spark.read.text(path).createOrReplaceTempView("t")
          checkRead("select value, length(value) from t")
          checkRead("select count(*) from t")
        }
      }
    }
  }

  test("JSON và CSV nén") {
    val json = (0 until 3000).map(i => s"""{"id":$i,"s":"x$i"}""").mkString("\n")
    val csv = "id,s\n" + (0 until 3000).map(i => s"$i,x$i").mkString("\n")
    codecs.foreach { case (extension, codec) =>
      withFiles(s"json.$extension", codec, Seq(Seq(json))) { path =>
        withTempView("t") {
          spark.read.schema("id int, s string").json(path).createOrReplaceTempView("t")
          checkRead("select id + 1, s from t")
        }
      }
      withFiles(s"csv.$extension", codec, Seq(Seq(csv))) { path =>
        withTempView("t") {
          spark.read.schema("id int, s string").option("header", "true").csv(path)
            .createOrReplaceTempView("t")
          checkRead("select id + 1, s from t")
        }
      }
    }
  }

  test("nhiều đoạn nén nối liền trong một file") {
    codecs.foreach { case (extension, codec) =>
      withFiles(s"txt.$extension", codec, Seq(Seq("a\nb", "c\nd\n", text))) { path =>
        withTempView("t") {
          spark.read.text(path).createOrReplaceTempView("t")
          // Đoạn deflate thứ hai do Spark đọc nên chỉ so kết quả
          checkNative("select value, length(value) from t")
        }
      }
    }
  }

  test("dòng khó giữa file nén thì Spark đọc phần còn lại") {
    val lines = (0 until 20000).map(i => s"""{"id":$i,"day":"2024-01-01"}""") :+
      """{"id":-1,"day":"2024-1-5"}"""
    withFiles("json.gz", gzip, Seq(Seq(lines.mkString("\n")))) { path =>
      withTempView("t") {
        spark.read.schema("id int, day date").json(path).createOrReplaceTempView("t")
        assert(metric("select id, day, id + 1 from t", "sparkFiles") > 0)
      }
    }
  }

  test("đuôi riêng của Spark thì Spark đọc") {
    Seq(("gzip", gzip), ("zstd", zstd)).foreach { case (extension, codec) =>
      withFiles(s"txt.$extension", codec, Seq(Seq("a\nb\nc"))) { path =>
        withTempView("t") {
          spark.read.text(path).createOrReplaceTempView("t")
          assert(metric("select value, length(value) from t", "sparkFiles") > 0)
        }
      }
    }
  }
}
