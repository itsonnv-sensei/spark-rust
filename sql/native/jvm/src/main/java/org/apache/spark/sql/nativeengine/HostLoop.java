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

import org.apache.spark.sql.vectorized.ColumnVector;

/** Vòng lặp sinh mã tính một biểu thức cho cả lô. Lớp con do `HostLoopCompiler` sinh ra. */
public abstract class HostLoop {
  private int row = 0;
  private boolean computing = false;

  /** `target` là bộ ghi cột đã đủ chỗ cho `rows` dòng. */
  public abstract void run(ColumnVector[] columns, int rows, Object target);

  /** Từ đây tới `leave` thì ngoại lệ thuộc về dòng `index`. */
  protected final void enter(int index) {
    row = index;
    computing = true;
  }

  protected final void leave() {
    computing = false;
  }

  /** Dòng đang tính lúc có ngoại lệ, âm khi lỗi không thuộc về dòng nào. */
  final int takeFailedRow() {
    int failed = computing ? row : -1;
    computing = false;
    return failed;
  }
}
