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

import java.math.{BigDecimal, BigInteger}

import scala.jdk.CollectionConverters._
import scala.util.Random

import org.apache.arrow.vector.VectorSchemaRoot

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnVector}
import org.apache.spark.unsafe.types.UTF8String

/** So từng giá trị với bộ đọc Arrow của Spark. */
class NativeColumnVectorSuite extends SparkFunSuite {

  private val random = new Random(42)

  private def decimal(precision: Int, scale: Int): Decimal = {
    // Độ dài ngẫu nhiên để có cả giá trị vừa 64 bit lẫn không vừa, ở cả hai dấu
    val digits = 1 + random.nextInt(precision)
    val text = Seq.fill(digits)(random.nextInt(10)).mkString
    val sign = if (random.nextBoolean()) "-" else ""
    Decimal(new BigDecimal(new BigInteger(sign + text), scale), precision, scale)
  }

  private val generators: Seq[(DataType, () => Any)] = Seq(
    BooleanType -> (() => random.nextBoolean()),
    ByteType -> (() => random.nextInt().toByte),
    ShortType -> (() => random.nextInt().toShort),
    IntegerType -> (() => random.nextInt()),
    LongType -> (() => random.nextLong()),
    FloatType -> (() => java.lang.Float.intBitsToFloat(random.nextInt())),
    DoubleType -> (() => java.lang.Double.longBitsToDouble(random.nextLong())),
    DateType -> (() => random.nextInt()),
    TimestampType -> (() => random.nextLong()),
    TimestampNTZType -> (() => random.nextLong()),
    StringType -> (() => UTF8String.fromString(random.nextString(random.nextInt(6)))),
    BinaryType -> (() => random.nextBytes(random.nextInt(6)))) ++
    Seq((1, 0), (9, 2), (18, 18), (19, 0), (20, 19), (38, 0), (38, 38)).map { case (p, s) =>
      DecimalType(p, s) -> (() => decimal(p, s))
    }

  private def read(column: ColumnVector, dataType: DataType, row: Int): Any = dataType match {
    case BooleanType => column.getBoolean(row)
    case ByteType => column.getByte(row)
    case ShortType => column.getShort(row)
    case IntegerType | DateType => column.getInt(row)
    case LongType | TimestampType | TimestampNTZType => column.getLong(row)
    case FloatType => java.lang.Float.floatToRawIntBits(column.getFloat(row))
    case DoubleType => java.lang.Double.doubleToRawLongBits(column.getDouble(row))
    case StringType => Option(column.getUTF8String(row)).map(_.toString)
    case BinaryType => Option(column.getBinary(row)).map(_.toSeq)
    case d: DecimalType =>
      Option(column.getDecimal(row, d.precision, d.scale))
        .map(v => (v.toJavaBigDecimal, v.precision, v.scale))
  }

  /** Mỗi lần gọi nạp lại đúng các vector cũ, như engine làm với batch kế tiếp. */
  private def fill(root: VectorSchemaRoot, rows: Int, nulls: Double): Unit = {
    val writer = ArrowWriter.create(root)
    writer.reset()
    (0 until rows).foreach { _ =>
      writer.write(InternalRow.fromSeq(generators.map { case (_, next) =>
        if (random.nextDouble() < nulls) null else next()
      }))
    }
    writer.finish()
  }

  test("đọc giống bộ đọc Arrow của Spark, kể cả khi dùng lại vector cho batch sau") {
    val schema = StructType(generators.zipWithIndex.map { case ((dataType, _), i) =>
      StructField(s"c$i", dataType)
    })
    val arrowSchema = ArrowUtils.toArrowSchema(schema, "UTC", true, false)
    val allocator = ArrowUtils.rootAllocator.newChildAllocator("test", 0, Long.MaxValue)
    val root = VectorSchemaRoot.create(arrowSchema, allocator)
    try {
      val owner = new Object
      val columns = root.getFieldVectors.asScala.toSeq.map(new NativeColumnVector(_, owner))
      Seq((1000, 0.0), (77, 0.3), (1, 1.0), (0, 0.0), (300, 0.9)).foreach { case (rows, nulls) =>
        fill(root, rows, nulls)
        columns.foreach(_.refresh())
        columns.zip(root.getFieldVectors.asScala).zip(schema).foreach { case ((mine, v), field) =>
          val expected = new ArrowColumnVector(v)
          withClue(s"$field, $rows dòng: ") {
            assert(mine.dataType() == expected.dataType())
            assert(mine.numNulls() == expected.numNulls())
            assert(mine.hasNull == expected.hasNull)
            (0 until rows).foreach { row =>
              assert(mine.isNullAt(row) == expected.isNullAt(row))
              if (!mine.isNullAt(row)) {
                assert(read(mine, field.dataType, row) == read(expected, field.dataType, row))
              }
            }
          }
        }
      }
    } finally {
      root.close()
      allocator.close()
    }
  }

  test("đọc ngoài batch hoặc sau khi batch bị bỏ thì ném lỗi, không đọc bộ nhớ lạ") {
    val schema = StructType(generators.zipWithIndex.map { case ((dataType, _), i) =>
      StructField(s"c$i", dataType)
    })
    val allocator = ArrowUtils.rootAllocator.newChildAllocator("test", 0, Long.MaxValue)
    val root = VectorSchemaRoot.create(
      ArrowUtils.toArrowSchema(schema, "UTC", true, false), allocator)
    try {
      val columns = root.getFieldVectors.asScala.toSeq.map(new NativeColumnVector(_, this))
      def checkFails(row: Int): Unit = columns.zip(schema).foreach { case (column, field) =>
        withClue(s"$field, dòng $row: ") {
          intercept[IndexOutOfBoundsException](column.isNullAt(row))
          intercept[IndexOutOfBoundsException](read(column, field.dataType, row))
        }
      }
      checkFails(0)
      fill(root, 10, 0.0)
      columns.foreach(_.refresh())
      checkFails(-1)
      checkFails(10)
      columns.foreach(_.invalidate())
      checkFails(0)
    } finally {
      root.close()
      allocator.close()
    }
  }
}
