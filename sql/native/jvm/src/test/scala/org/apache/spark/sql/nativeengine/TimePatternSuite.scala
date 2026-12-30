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

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.{LocalDateTime, ZonedDateTime, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.Locale

import scala.util.Random

import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SQLConf

/** Đọc và viết thời gian theo mẫu, so với Spark trên nhiều chuỗi sinh ngẫu nhiên. */
class TimePatternSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.timestampNanosTypes.enabled", "true")
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")

  private val Corrected = SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "CORRECTED"
  private val NoAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val LaxMode = SQLConf.ANSI_ENABLED.key -> "false"
  private val StrictMode = SQLConf.ANSI_ENABLED.key -> "true"

  private def zone(id: String): (String, String) = SQLConf.SESSION_LOCAL_TIMEZONE.key -> id

  // Ký tự dùng để làm hỏng chuỗi
  private val Noise = "0123456789-/:.,_ TZz+APMapmé"

  private val Offsets = Seq(0, 25200, -28800, 20700, -34200, -28378)

  // Ngày nhuận, giờ đổi mùa và các mốc lịch cũ
  private val Special = Seq(
    LocalDateTime.of(2020, 2, 29, 23, 59, 59, 999999999),
    LocalDateTime.of(2021, 3, 14, 2, 30, 0),
    LocalDateTime.of(2021, 11, 7, 1, 30, 0, 1000),
    LocalDateTime.of(1, 1, 1, 0, 0, 0),
    LocalDateTime.of(1582, 10, 4, 12, 0, 0),
    LocalDateTime.of(1883, 11, 18, 12, 4, 5),
    LocalDateTime.of(9999, 12, 31, 23, 59, 59))

  private def moment(random: Random): ZonedDateTime = {
    val offset = ZoneOffset.ofTotalSeconds(Offsets(random.nextInt(Offsets.length)))
    val local = if (random.nextInt(10) == 0) {
      Special(random.nextInt(Special.length))
    } else {
      LocalDateTime.of(1950 + random.nextInt(130), 1 + random.nextInt(12),
        1 + random.nextInt(28), random.nextInt(24), random.nextInt(60), random.nextInt(60),
        random.nextInt(1000000000))
    }
    ZonedDateTime.of(local, offset)
  }

  // Mỗi chuỗi hỏng nhiều nhất một chỗ, để năm không lớn tới mức tràn số
  private def damage(random: Random, text: String): String = {
    val at = random.nextInt(text.length)
    val noise = Noise.charAt(random.nextInt(Noise.length))
    random.nextInt(14) match {
      case 0 => text.substring(0, at) + noise + text.substring(at)
      case 1 => text.updated(at, noise)
      case 2 => text.substring(0, at) + text.substring(at + 1)
      case 3 => text.substring(0, at)
      case 4 => " " + text
      case 5 => text + " "
      case 6 => text.replaceFirst("28", "29")
      case 7 => text.replaceFirst("(?<=\\D|^)(0[1-9]|1[0-2])(?=\\D|$)", "13")
      case 8 => text.toUpperCase(Locale.ROOT)
      case 9 => text.toLowerCase(Locale.ROOT)
      case _ => text
    }
  }

  private def strings(pattern: String, seed: Int): Seq[String] = {
    val random = new Random(seed)
    val formatter = DateTimeFormatter.ofPattern(pattern, Locale.US)
    val made = Seq.fill(200)(damage(random, formatter.format(moment(random))))
    made ++ Seq(null, "", "abc")
  }

  // Dựng từ RDD để trình tối ưu không tính sẵn câu truy vấn
  private def view(name: String, values: Seq[String]): Unit = {
    val rows = values.zipWithIndex.map { case (s, id) => (id.toLong, s) }
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 3)).toDF("id", "s")
      .createOrReplaceTempView(name)
  }

  private val ReadPatterns = Seq(
    "yyyyMMdd", "yyyyMMddHHmmss", "yyyyMMddHHmmss.SSS", "yyyyMMddHHmmssSSS",
    "yyMMddHHmmssSSS", "M/d/yyyy", "d.M.yy", "H:mm", "Hmm", "y-M-d H:m:s", "dd-MMM-yyyy",
    "MMMM d, yyyy", "yyyy-MM-dd hh:mm:ss a", "h:mm a, MMM d yyyy", "MM/dd/yyyy KK:mm a",
    "kk:mm yyyy-MM-dd", "yyyy-MM-dd[ HH:mm[:ss]]", "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]",
    "yyyy-MM-dd HH:mm:ssZ", "yyyy-MM-dd HH:mm:ssX", "yyyy-MM-dd HH:mm:ss.SSSSSSXXXXX",
    "yyyy-MM-dd HH:mm:ss.SSS'Z'", "MMddHHmm")

  ReadPatterns.zipWithIndex.foreach { case (pattern, seed) =>
    test(s"đọc chuỗi theo mẫu $pattern") {
      view("p", strings(pattern, seed))
      Seq("UTC", "America/Los_Angeles").foreach { id =>
        withClue(s"múi giờ $id: ") {
          withEachAnsiMode {
            checkNative(s"""select id, try_to_timestamp(s, "$pattern") as r from p""",
              Corrected, zone(id))
          }
          // Chế độ ANSI báo lỗi ở dòng đầu tiên gặp nên chỉ so khi tắt
          checkNative(
            s"""select id, to_timestamp(s, "$pattern") as a, to_date(s, "$pattern") as b,
               | unix_timestamp(s, "$pattern") as c, to_unix_timestamp(s, "$pattern") as d,
               | to_timestamp_ntz(s, "$pattern") as e from p""".stripMargin,
            Corrected, zone(id), LaxMode)
        }
      }
    }
  }

  test("chế độ ANSI báo lỗi đọc chuỗi giống Spark") {
    view("bad", Seq("1/2/2020", "12/31/2020", "1/32/2020"))
    checkNativeFails("""select to_timestamp(s, "M/d/yyyy") as r from bad where id = 2""",
      "CANNOT_PARSE_TIMESTAMP", Corrected, NoAqe, StrictMode)
  }

  test("chính sách EXCEPTION: chuỗi mà bộ đọc cũ đọc được phải báo lỗi nâng cấp") {
    view("old", Seq("2020-01-02", "abc", "2020-1-2"))
    val exception = SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "EXCEPTION"
    Seq("try_to_timestamp", "to_timestamp", "unix_timestamp").foreach { function =>
      val query = s"""select id, $function(s, "yyyy-MM-dd") as r from old"""
      checkNative(s"$query where id < 2", exception, LaxMode)
      checkNativeFails(s"$query where id = 2", "INCONSISTENT_BEHAVIOR_CROSS_VERSION",
        exception, LaxMode, NoAqe)
    }
    checkNativeFails("""select try_to_timestamp(s, "yyyy-MM-dd") as r from old where id = 2""",
      "INCONSISTENT_BEHAVIOR_CROSS_VERSION", exception, StrictMode, NoAqe)
    checkNativeFails("""select to_timestamp(s, "yyyy-MM-dd") as r from old where id = 1""",
      "CANNOT_PARSE_TIMESTAMP", exception, StrictMode, NoAqe)
  }

  test("chính sách LEGACY để Spark đọc chuỗi") {
    view("leg", Seq("2020-01-02 03:04:05"))
    val legacy = SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "LEGACY"
    Seq("try_to_timestamp", "unix_timestamp").foreach { function =>
      checkFallback(s"""select $function(s, "yyyy-MM-dd HH:mm:ss") as r from leg""",
        FallbackReason.EXPRESSION, legacy, LaxMode)
    }
  }

  test("mẫu đọc ngoài phần hỗ trợ do Spark chạy") {
    view("other", Seq("2020-01-02", "100", "abc", null))
    Seq("D", "yyyy-MM-dd GG", "HH:mm a", "x", "z").foreach { pattern =>
      checkFallback(s"""select try_to_timestamp(s, "$pattern") as r from other""",
        FallbackReason.EXPRESSION, Corrected)
    }
  }

  private val ShowPatterns = Seq(
    "Q QQ QQQ QQQQ q qq", "L LL M MM", "yyyy-MM-dd", "X XX XXX XXXX XXXXX",
    "x xx xxx xxxx xxxxx", "Z ZZ ZZZ ZZZZ ZZZZZ", "O OOOO", "yyyy-MM-dd HH:mm:ss VV",
    "[yyyy-MM-dd] HH[:mm[:ss]]", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")

  test("date_format và from_unixtime với chữ múi giờ, quý và đoạn tuỳ chọn") {
    createData("shown", "select id, -12219292800 + id * 77777777 + id % 60 as v, " +
      "timestamp_micros((-12219292800 + id * 77777777 + id % 60) * 1000000 + id * 12345) " +
      "as t from range(0, 200)")
    val zones = Seq("UTC", "America/Los_Angeles", "Asia/Kathmandu", "Australia/Lord_Howe",
      "+07:30")
    zones.foreach { id =>
      ShowPatterns.foreach { pattern =>
        checkNative(
          s"""select id, date_format(t, "$pattern") as a, from_unixtime(v, "$pattern") as b
             | from shown""".stripMargin, Corrected, zone(id))
      }
    }
  }

  // Ghi một file, bảng `files` được xoá sau khi chạy xong
  private def withLines(name: String, lines: Seq[String])(f: String => Unit): Unit =
    withTempPath { dir =>
      dir.mkdirs()
      Files.write(new File(dir, name).toPath, lines.mkString("\n").getBytes(UTF_8))
      withTempView("files")(f(dir.getPath))
    }

  private val FileSchema = "id INT, day DATE, at TIMESTAMP"

  test("đọc CSV với dateFormat và timestampFormat có tên tháng, AM và PM") {
    val good = Seq("1,1/2/2020,5-Sep-2021 1:05 PM", "2,12/31/1999,29-Feb-2020 12:00 am", "5,,")
    // Dòng hỏng khiến engine nhờ Spark đọc cả đoạn nên đặt ở file riêng
    val bad = good ++ Seq("3,2/30/2020,1-Jan-2020 13:00 PM", "4,1/2/20,x")
    Seq(good, bad).foreach { lines =>
      withLines("a.csv", lines) { path =>
        spark.read.schema(FileSchema)
          .options(Map("dateFormat" -> "M/d/yyyy", "timestampFormat" -> "d-MMM-yyyy h:mm a"))
          .csv(path).createOrReplaceTempView("files")
        Seq("UTC", "America/Los_Angeles").foreach { id =>
          checkNative("select * from files", Corrected, zone(id))
        }
      }
    }
  }

  test("đọc JSON với dateFormat hai chữ số năm và trường số liền nhau") {
    val good = Seq(
      """{"id":1,"day":"02.01.20","at":"20200102030405"}""",
      """{"id":2,"day":"29.02.24","at":"19991231235959"}""",
      """{"id":4}""")
    val bad = good ++ Seq(
      """{"id":5,"day":"29.02.21","at":"20211301000000"}""",
      """{"id":3,"day":"2.1.2020","at":"x"}""")
    Seq(good, bad).foreach { lines =>
      withLines("a.json", lines) { path =>
        spark.read.schema(FileSchema)
          .options(Map("dateFormat" -> "dd.MM.yy", "timestampFormat" -> "yyyyMMddHHmmss"))
          .json(path).createOrReplaceTempView("files")
        Seq("UTC", "America/Los_Angeles").foreach { id =>
          checkNative("select * from files", Corrected, zone(id))
        }
      }
    }
  }

  test("đọc ra TIMESTAMP nano giây, cả hai họ và ba độ chính xác") {
    val pattern = "yyyy-MM-dd HH:mm:ss.SSSSSSSSS"
    view("nanos", strings(pattern, 100))
    Seq("TIMESTAMP_LTZ", "TIMESTAMP_NTZ").foreach { family =>
      withEachAnsiMode {
        Seq(7, 8, 9).foreach { p =>
          checkNative(s"""select id, try_to_timestamp(s, "$pattern", $p) as r from nanos""",
            Corrected, "spark.sql.timestampType" -> family, zone("America/Los_Angeles"))
        }
      }
    }
  }
}
