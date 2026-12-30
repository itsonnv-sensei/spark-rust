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

import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8

import scala.jdk.CollectionConverters._
import scala.util.Random

import org.apache.arrow.memory.{BufferAllocator, OutOfMemoryException}
import org.apache.arrow.vector.VectorSchemaRoot

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.unsafe.types.UTF8String

/** So bộ ghi Arrow của engine với ArrowWriter của Spark trên cùng dữ liệu. */
class RowToArrowReaderSuite extends SparkFunSuite {

  private val zone = "Asia/Ho_Chi_Minh"

  private val schema: StructType = StructType(Seq(
    BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DateType,
    TimestampType, TimestampNTZType, DecimalType(5, 2), DecimalType(18, 0), DecimalType(19, 4),
    DecimalType(38, 10), StringType, BinaryType
  ).zipWithIndex.map { case (t, i) => StructField(s"c$i", t) })

  private def value(random: Random, dataType: DataType): Any = dataType match {
    case BooleanType => random.nextBoolean()
    case ByteType => random.nextInt().toByte
    case ShortType => random.nextInt().toShort
    case IntegerType | DateType => random.nextInt()
    case LongType | TimestampType | TimestampNTZType => random.nextLong()
    case FloatType => if (random.nextInt(8) == 0) Float.NaN else random.nextGaussian().toFloat
    case DoubleType => if (random.nextInt(8) == 0) -0.0 else random.nextGaussian()
    case DecimalType.Fixed(p, s) =>
      val digits = BigInt(p * 3, random) % BigInt(10).pow(p)
      Decimal(BigDecimal(if (random.nextBoolean()) digits else -digits, s), p, s)
    // Có cả byte sai UTF-8
    case _: StringType => UTF8String.fromBytes(random.nextBytes(random.nextInt(20)))
    case BinaryType => random.nextBytes(random.nextInt(20))
  }

  private def rowsOf(count: Int, nullEvery: Int = 5): Seq[InternalRow] = {
    val random = new Random(count)
    Seq.fill(count) {
      InternalRow.fromSeq(schema.map { field =>
        if (nullEvery > 0 && random.nextInt(nullEvery) == 0) null
        else value(random, field.dataType)
      })
    }
  }

  private def withAllocator(limit: Long = Long.MaxValue)(f: BufferAllocator => Unit): Unit = {
    val allocator = ArrowUtils.rootAllocator.newChildAllocator("row to arrow", 0, limit)
    try {
      f(allocator)
      assert(allocator.getAllocatedMemory == 0, "chưa trả hết bộ nhớ")
    } finally {
      allocator.close()
    }
  }

  private def contents(root: VectorSchemaRoot): Seq[Seq[Any]] =
    root.getFieldVectors.asScala.toSeq.map { vector =>
      assert(vector.getValueCount == root.getRowCount)
      (0 until root.getRowCount).map(vector.getObject(_) match {
        case bytes: Array[Byte] => bytes.toSeq
        case text: org.apache.arrow.vector.util.Text => text.copyBytes().toSeq
        case d: java.lang.Double => java.lang.Double.doubleToRawLongBits(d)
        case f: java.lang.Float => java.lang.Float.floatToRawIntBits(f)
        case other => other
      })
    }

  private def read(
      allocator: BufferAllocator,
      rows: Iterator[InternalRow],
      schema: StructType,
      maxRecords: Int,
      maxBytes: Long): (Seq[Seq[Seq[Any]]], Seq[Int], Option[Throwable]) = {
    val metric = new SQLMetric("sum")
    val reader = new RowToArrowReader(allocator, rows, schema, zone, maxRecords, maxBytes, metric)
    try {
      val batches = Seq.newBuilder[Seq[Seq[Any]]]
      val counts = Seq.newBuilder[Int]
      val error = try {
        while (reader.loadNextBatch()) {
          batches += contents(reader.getVectorSchemaRoot)
          counts += reader.getVectorSchemaRoot.getRowCount
        }
        None
      } catch {
        case e: IOException => Some(e.getCause)
      }
      assert(metric.value == counts.result().map(_.toLong).sum)
      (batches.result(), counts.result(), error)
    } finally {
      reader.close()
    }
  }

  /** Cách cũ: ghi từng dòng bằng ArrowWriter và hỏi kích thước sau mỗi dòng. */
  private def expected(
      allocator: BufferAllocator,
      rows: Seq[InternalRow],
      schema: StructType,
      maxRecords: Int,
      maxBytes: Long): (Seq[Seq[Seq[Any]]], Seq[Int]) = {
    val arrow = ArrowUtils.toArrowSchema(
      schema, zone, errorOnDuplicatedFieldNames = false, largeVarTypes = false)
    val root = VectorSchemaRoot.create(arrow, allocator)
    try {
      val writer = ArrowWriter.create(root)
      val batches = Seq.newBuilder[Seq[Seq[Any]]]
      val counts = Seq.newBuilder[Int]
      val input = rows.iterator
      while (input.hasNext) {
        writer.reset()
        var count = 0
        do {
          writer.write(input.next())
          count += 1
        } while (input.hasNext && count < maxRecords &&
          !(maxBytes > 0 && writer.sizeInBytes() >= maxBytes))
        writer.finish()
        batches += contents(root)
        counts += count
      }
      (batches.result(), counts.result())
    } finally {
      root.close()
    }
  }

  private def check(
      rows: Seq[InternalRow],
      schema: StructType,
      maxRecords: Int,
      maxBytes: Long): Seq[Int] = {
    var counts = Seq.empty[Int]
    withAllocator() { allocator =>
      val (batches, sizes, error) = read(allocator, rows.iterator, schema, maxRecords, maxBytes)
      val (expectedBatches, expectedSizes) =
        expected(allocator, rows, schema, maxRecords, maxBytes)
      assert(error.isEmpty)
      assert(sizes == expectedSizes, s"chỗ dừng batch khác, $maxRecords dòng, $maxBytes byte")
      assert(batches == expectedBatches)
      counts = sizes
    }
    counts
  }

  test("mọi kiểu với số dòng quanh ranh giới của bitmap và của lần nới bộ đệm") {
    Seq(1, 7, 8, 9, 64, 4095, 4096, 4097, 8193).foreach { count =>
      check(rowsOf(count), schema, 100000, 0)
    }
    check(rowsOf(300, nullEvery = 0), schema, 100, 0)
    check(rowsOf(300, nullEvery = 1), schema, 100, 0)
  }

  test("dòng UnsafeRow cho kết quả như dòng thường") {
    val project = UnsafeProjection.create(schema)
    check(rowsOf(1000).map(project(_).copy()), schema, 333, 0)
  }

  test("batch dừng theo số byte ở đúng dòng mà ArrowWriter dừng") {
    val rows = rowsOf(3000)
    val stops = Seq(1L, 200L, 1000L, 4096L, 50000L).map(check(rows, schema, 700, _))
    assert(stops.head.forall(_ == 1) && stops.last.head > 1)
    Seq(StringType, BinaryType, BooleanType, DecimalType(38, 0)).foreach { t =>
      val single = StructType(Seq(StructField("c", t)))
      val random = new Random(1)
      val values = Seq.fill(2000) {
        InternalRow(if (random.nextInt(3) == 0) null else value(random, t))
      }
      Seq(1L, 100L, 1000L, 10000L).foreach(check(values, single, 1500, _))
    }
  }

  test("DECIMAL vượt precision thành null") {
    val single = StructType(Seq(
      StructField("a", DecimalType(4, 2)), StructField("b", DecimalType(20, 2))))
    val rows = Seq("99.99", "-99.99", "100.00", "0.00").map { text =>
      InternalRow(Decimal(BigDecimal(text), 5, 2), Decimal(BigDecimal(text) * 1e16, 38, 2))
    } :+ InternalRow(Decimal(BigDecimal("1.00"), 5, 2),
      Decimal(BigDecimal("1000000000000000000.00"), 38, 2))
    check(rows, single, 10, 0)
  }

  test("không có cột nào vẫn giữ số dòng") {
    val empty = StructType(Nil)
    assert(check(Seq.fill(25)(InternalRow.empty), empty, 10, 0) == Seq(10, 10, 5))
    withAllocator() { allocator =>
      assert(read(allocator, Iterator.empty, schema, 10, 0) == ((Nil, Nil, None)))
    }
  }

  test("chuỗi dài làm vùng dữ liệu phải nới nhiều lần") {
    val single = StructType(Seq(StructField("s", StringType)))
    val rows = Seq(0, 1, 100000, 0, 3000000, 5).map { length =>
      InternalRow(UTF8String.fromBytes(("ế" * length).getBytes(UTF_8)))
    }
    check(rows, single, 100, 0)
    check(rows, single, 100, 200000)
  }

  test("nguồn lỗi giữa batch thì trả các dòng trước rồi mới báo") {
    val rows = rowsOf(50)
    withAllocator() { allocator =>
      val source = rows.iterator ++ Iterator.continually[InternalRow] {
        throw new IllegalStateException("hỏng")
      }
      val (_, sizes, error) = read(allocator, source, schema, 40, 0)
      assert(sizes == Seq(40, 10))
      assert(error.exists(_.getMessage == "hỏng"))
    }
  }

  test("hết bộ nhớ giữa chừng thì báo lỗi và trả hết vùng đã cấp") {
    withAllocator(limit = 1L << 20) { allocator =>
      val (_, _, error) = read(allocator, rowsOf(20000).iterator, schema, 20000, 0)
      assert(error.exists(_.isInstanceOf[OutOfMemoryException]), error)
    }
  }
}
