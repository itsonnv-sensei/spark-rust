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

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.sql.Row
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

/** ignoreMissingFiles, INTERVAL và TIME lồng nhau, field ID và cấu hình ghi riêng từng cột. */
class ParquetOptionSuite extends ParquetTestBase {

  private val readIds = SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true"

  private def withId(id: Int): Metadata =
    new MetadataBuilder().putLong("parquet.field.id", id.toLong).build()

  private def writeRows(schema: StructType, rows: Seq[Row], path: File): Unit =
    writeParquet(spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema), path)

  private def footer(dir: File): ParquetMetadata = {
    val files = dir.listFiles().filter(_.getName.endsWith(".parquet"))
    assert(files.length == 1, files.mkString(", "))
    val input = HadoopInputFile.fromPath(
      new Path(files.head.toURI), spark.sessionState.newHadoopConf())
    Utils.tryWithResource(ParquetFileReader.open(input))(_.getFooter)
  }

  /** Ghi một câu truy vấn bằng Spark rồi bằng Rust, trả hai thư mục theo đúng thứ tự đó. */
  private def writeBoth(
      query: String,
      root: File,
      options: Map[String, String],
      confs: (String, String)*): Seq[File] =
    Seq(false, true).map { engine =>
      val path = new File(root, engine.toString)
      withSQLConf(((NativeEngineConf.ENABLED.key -> engine.toString) +: confs): _*) {
        spark.sql(query).write.options(options).parquet(path.getCanonicalPath)
      }
      path
    }

  private def checkWrittenByRust(dir: File): Unit =
    assert(footer(dir).getFileMetaData.getCreatedBy.startsWith("parquet-rs"))

  private def schemaOf(dir: File): String =
    footer(dir).getFileMetaData.getSchema.toString.replace(" columnorder(TYPE_DEFINED_ORDER)", "")

  test("ignoreMissingFiles bỏ qua file đã bị xoá như FileScanRDD") {
    withTempPath { path =>
      writeParquet(spark.range(0, 30, 1, 3).selectExpr("id"), path)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        val files = path.listFiles().filter(_.getName.endsWith(".parquet")).sortBy(_.getName)
        assert(files.length == 3 && files.head.delete())
        // File mất không mở được nên được tính là file Spark đọc
        checkFiles("select id + 1 from t where id >= 0", 2, 1)(
          SQLConf.IGNORE_MISSING_FILES.key -> "true")
      }
    }
  }

  test("INTERVAL ANSI và TIME trong ARRAY, MAP và STRUCT do Rust đọc") {
    withTempPath { path =>
      writeParquet(spark.range(0, 100, 1, 1).selectExpr(
        "id",
        "array(make_ym_interval(0, cast(id as int)), null) as months",
        "map(make_dt_interval(cast(id as int)), make_time(cast(id % 24 as int), 1, 2)) as keyed",
        """case when id % 7 != 0 then named_struct(
          |  'd', make_dt_interval(0, cast(id % 24 as int)),
          |  't', make_time(cast(id % 24 as int), 30, 0)) end as st""".stripMargin,
        """array(named_struct('t', make_time(1, 2, 3.5),
          |  'y', make_ym_interval(cast(id as int), 2))) as deep""".stripMargin), path)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkReadByRust("select id + 1, months, keyed, st, deep from t")
        checkReadByRust("select months[0], st.d, st.t, deep[0].y from t where id > 50")
      }
    }
  }

  test("đọc theo field ID khi tên cột đã đổi") {
    withTempPath { path =>
      val written = new StructType()
        .add("a", IntegerType, true, withId(1))
        .add("b", StringType, true, withId(2))
        .add("s", new StructType()
          .add("x", LongType, true, withId(4))
          .add("y", IntegerType, true, withId(5)), true, withId(3))
      writeRows(written, (0 until 50).map(i => Row(i, s"k$i", Row(i * 2L, i * 3))), path)
      val requested = new StructType()
        .add("renamed_b", StringType, true, withId(2))
        .add("renamed_a", IntegerType, true, withId(1))
        .add("grp", new StructType()
          .add("second", IntegerType, true, withId(5))
          .add("first", LongType, true, withId(4))
          .add("gone", IntegerType, true, withId(9)), true, withId(3))
        .add("missing", IntegerType, true, withId(7))
      withTempView("t") {
        spark.read.schema(requested).parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkReadByRust("select * from t", readIds)
        checkReadByRust("select renamed_a + 1, grp.first from t where renamed_b = 'k3'", readIds)
        checkReadByRust("select renamed_b from t where renamed_a > 40", readIds)
      }
    }
  }

  test("file không có field ID thì Spark báo lỗi, trừ khi bật ignoreMissing") {
    withTempPath { path =>
      writeParquet(spark.range(0, 10, 1, 1).selectExpr("cast(id as int) as a"), path)
      val requested = new StructType().add("zz", IntegerType, true, withId(1))
      withTempView("t") {
        spark.read.schema(requested).parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        val (error, _) = compare("select * from t", Seq(readIds))
        assert(error.isInstanceOf[Failure], error)
        checkFiles("select * from t", 1, 0)(
          readIds, SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key -> "true")
      }
    }
  }

  test("hai cột trùng field ID thì để Spark báo lỗi") {
    withTempPath { path =>
      val written = new StructType()
        .add("a", IntegerType, true, withId(1))
        .add("b", IntegerType, true, withId(1))
      writeRows(written, Seq(Row(1, 2)), path)
      val requested = new StructType().add("c", IntegerType, true, withId(1))
      withTempView("t") {
        spark.read.schema(requested).parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        val (error, _) = compare("select * from t", Seq(readIds))
        assert(error.isInstanceOf[Failure], error)
      }
    }
  }

  Seq("false", "true").foreach { legacy =>
    test(s"field ID do Rust ghi giống Spark, writeLegacyFormat=$legacy") {
      val schema = new StructType()
        .add("a", IntegerType, true, withId(1))
        .add("s", new StructType()
          .add("x", LongType, true, withId(3))
          .add("y", StringType, true), true, withId(2))
        .add("l", ArrayType(new StructType().add("z", IntegerType, true, withId(5))),
          true, withId(4))
        .add("m", MapType(StringType, new StructType().add("w", IntegerType, true, withId(7))),
          true, withId(6))
      val rows = (0 until 20).map { i =>
        Row(i, Row(i.toLong, s"k$i"), Seq(Row(i)), Map(s"$i" -> Row(i)))
      }
      withTempView("ids") {
        spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
          .createOrReplaceTempView("ids")
        withTempPath { root =>
          val Seq(expected, actual) = writeBoth("select * from ids where a >= 0",
            root, Map.empty, SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacy)
          checkWrittenByRust(actual)
          assert(schemaOf(actual) == schemaOf(expected))
        }
      }
    }
  }

  test("tắt từ điển riêng một cột khi ghi") {
    createData("nguon", "select id % 3 as a, id % 5 as b from range(0, 1000)", partitions = 1)
    withTempPath { root =>
      val Seq(expected, actual) = writeBoth(
        "select * from nguon where a >= 0", root, Map("parquet.enable.dictionary#a" -> "false"))
      checkWrittenByRust(actual)
      def dictionaries(dir: File): Seq[(String, Boolean)] =
        footer(dir).getBlocks.asScala.toSeq.flatMap(_.getColumns.asScala.map { column =>
          column.getPath.toDotString -> column.getEncodings.asScala.exists(_.usesDictionary())
        })
      assert(dictionaries(actual) == dictionaries(expected))
      assert(dictionaries(actual) == Seq("a" -> false, "b" -> true))
    }
  }
}
