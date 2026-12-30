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

package org.apache.spark.sql.nativeengine;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Objects;

import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;

import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.CalendarIntervalType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampLTZNanosType;
import org.apache.spark.sql.types.TimestampNTZNanosType;
import org.apache.spark.sql.types.VariantType;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * Một cột kết quả của engine, đọc thẳng bộ nhớ của vector Arrow.
 *
 * Đọc thẳng bộ nhớ vì bộ đọc Arrow chung của Spark chậm hơn hẳn. Mọi lần đọc vẫn kiểm tra số
 * dòng, vì đọc bộ nhớ đã trả sẽ làm sập JVM.
 */
final class NativeColumnVector extends ColumnVector {

  private final FieldVector vector;
  /** Khi đối tượng này bị dọn thì chắc chắn không còn ai đọc batch. */
  final Object owner;
  /** Phần tử của ARRAY, khoá và giá trị của MAP, hoặc các trường của kiểu dạng STRUCT. */
  private final NativeColumnVector[] children;

  private int rowCount = 0;
  private int nullCount = 0;
  /** Bằng 0 khi cột không có null. */
  private long validity = 0;
  private long offsets = 0;
  private long data = 0;

  /** Kiểu suy ra từ Arrow, chỉ dùng khi không có kiểu dạng STRUCT riêng của Spark. */
  NativeColumnVector(FieldVector vector, Object owner) {
    this(vector, ArrowUtils.fromArrowField(vector.getField()), owner);
  }

  NativeColumnVector(FieldVector vector, DataType dataType, Object owner) {
    super(dataType);
    this.vector = vector;
    this.owner = owner;
    this.children = childrenOf(vector, dataType, owner);
  }

  private static NativeColumnVector[] childrenOf(
      FieldVector vector, DataType dataType, Object owner) {
    FieldVector parent = vector;
    // MAP là danh sách các struct gồm khoá và giá trị nên bỏ qua lớp struct đó
    if (vector instanceof MapVector map) {
      parent = map.getDataVector();
    }
    DataType[] types = childTypes(dataType);
    NativeColumnVector[] children = new NativeColumnVector[types.length];
    for (int i = 0; i < types.length; i++) {
      FieldVector child = parent.getChildrenFromFields().get(i);
      children[i] = new NativeColumnVector(child, types[i], owner);
    }
    return children;
  }

  private static DataType[] childTypes(DataType dataType) {
    if (dataType instanceof ArrayType array) {
      return new DataType[] {array.elementType()};
    } else if (dataType instanceof MapType map) {
      return new DataType[] {map.keyType(), map.valueType()};
    } else if (dataType instanceof StructType struct) {
      return Arrays.stream(struct.fields()).map(StructField::dataType).toArray(DataType[]::new);
    } else if (dataType instanceof CalendarIntervalType) {
      return new DataType[] {
        DataTypes.IntegerType, DataTypes.IntegerType, DataTypes.LongType};
    } else if (dataType instanceof TimestampNTZNanosType ||
        dataType instanceof TimestampLTZNanosType) {
      return new DataType[] {DataTypes.LongType, DataTypes.ShortType};
    } else if (dataType instanceof VariantType) {
      return new DataType[] {DataTypes.BinaryType, DataTypes.BinaryType};
    }
    return new DataType[0];
  }

  /** Vector Arrow bên dưới, để chuyển thẳng batch vào đoạn Rust sau. */
  FieldVector vector() {
    return vector;
  }

  /** Trỏ tới batch vừa nạp vào vector Arrow. */
  void refresh() {
    nullCount = vector.getNullCount();
    validity = nullCount == 0 ? 0 : vector.getValidityBufferAddress();
    boolean isList = vector instanceof ListVector;
    offsets = isList || vector instanceof BaseVariableWidthVector
      ? vector.getOffsetBufferAddress() : 0;
    data = isList || vector instanceof StructVector ? 0 : vector.getDataBufferAddress();
    rowCount = vector.getValueCount();
    for (NativeColumnVector child : children) {
      child.refresh();
    }
  }

  /** Gọi trước khi bộ nhớ của batch bị trả, để lần đọc muộn nhận ngoại lệ. */
  void invalidate() {
    rowCount = 0;
    nullCount = 0;
    for (NativeColumnVector child : children) {
      child.invalidate();
    }
  }

  /** Bộ nhớ thuộc về lần chạy của engine nên không trả ở đây. */
  @Override
  public void close() {}

  @Override
  public void closeIfFreeable() {}

  @Override
  public boolean hasNull() {
    return nullCount > 0;
  }

  @Override
  public int numNulls() {
    return nullCount;
  }

  @Override
  public boolean isNullAt(int rowId) {
    Objects.checkIndex(rowId, rowCount);
    return validity != 0 && !bit(validity, rowId);
  }

  @Override
  public boolean getBoolean(int rowId) {
    Objects.checkIndex(rowId, rowCount);
    return bit(data, rowId);
  }

  private static boolean bit(long address, int index) {
    return (Platform.getByte(null, address + (index >> 3)) >> (index & 7) & 1) != 0;
  }

  @Override
  public byte getByte(int rowId) {
    return Platform.getByte(null, address(rowId, 1));
  }

  @Override
  public short getShort(int rowId) {
    return Platform.getShort(null, address(rowId, 2));
  }

  @Override
  public int getInt(int rowId) {
    return Platform.getInt(null, address(rowId, 4));
  }

  @Override
  public long getLong(int rowId) {
    return Platform.getLong(null, address(rowId, 8));
  }

  @Override
  public float getFloat(int rowId) {
    return Platform.getFloat(null, address(rowId, 4));
  }

  @Override
  public double getDouble(int rowId) {
    return Platform.getDouble(null, address(rowId, 8));
  }

  private long address(int rowId, long width) {
    return data + Objects.checkIndex(rowId, rowCount) * width;
  }

  @Override
  public Decimal getDecimal(int rowId, int precision, int scale) {
    if (isNullAt(rowId)) return null;
    long address = address(rowId, 16);
    long low = Platform.getLong(null, address);
    if (precision <= Decimal.MAX_LONG_DIGITS()) {
      return Decimal.createUnsafe(low, precision, scale);
    }
    long high = Platform.getLong(null, address + 8);
    BigDecimal value;
    if (high == low >> 63) {
      value = BigDecimal.valueOf(low, scale);
    } else {
      byte[] bytes = new byte[16];
      Platform.putLong(bytes, Platform.BYTE_ARRAY_OFFSET, Long.reverseBytes(high));
      Platform.putLong(bytes, Platform.BYTE_ARRAY_OFFSET + 8, Long.reverseBytes(low));
      value = new BigDecimal(new BigInteger(bytes), scale);
    }
    return Decimal.apply(value, precision, scale);
  }

  @Override
  public UTF8String getUTF8String(int rowId) {
    if (isNullAt(rowId)) return null;
    int start = offset(rowId);
    return UTF8String.fromAddress(null, data + start, offset(rowId + 1) - start);
  }

  @Override
  public byte[] getBinary(int rowId) {
    if (isNullAt(rowId)) return null;
    int start = offset(rowId);
    byte[] bytes = new byte[offset(rowId + 1) - start];
    Platform.copyMemory(null, data + start, bytes, Platform.BYTE_ARRAY_OFFSET, bytes.length);
    return bytes;
  }

  private int offset(int index) {
    return Platform.getInt(null, offsets + index * 4L);
  }

  @Override
  public ColumnarArray getArray(int rowId) {
    if (isNullAt(rowId)) return null;
    int start = offset(rowId);
    return new ColumnarArray(children[0], start, offset(rowId + 1) - start);
  }

  @Override
  public ColumnarMap getMap(int rowId) {
    if (isNullAt(rowId)) return null;
    int start = offset(rowId);
    return new ColumnarMap(children[0], children[1], start, offset(rowId + 1) - start);
  }

  @Override
  public ColumnVector getChild(int ordinal) {
    return children[ordinal];
  }
}
