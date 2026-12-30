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

import java.io.{File, IOException}

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.spark.SparkEnv
import org.apache.spark.internal.{config, Logging}
import org.apache.spark.internal.LogKeys.PATH
import org.apache.spark.memory.{MemoryConsumer, TaskMemoryManager}

/**
 * Bộ nhớ Rust xin của một lần chạy. Các hàm được gọi từ upcall nên không để lọt ngoại lệ.
 */
private[nativeengine] class NativeTaskMemory(manager: TaskMemoryManager, spiller: Long => Unit)
  extends MemoryConsumer(manager, manager.getTungstenMemoryMode) with Logging {

  // Số byte đã giao cho Rust mà chưa nhận lại
  private var held = 0L
  @volatile private var closed = false
  // Lỗi đầu tiên khi xin bộ nhớ, ví dụ bên khác bị ép ghi ra đĩa mà ghi không được
  @volatile private var refusal: Option[Throwable] = None

  /**
   * Lỗi mà lần đọc hiện tại phải ném lại, vì upcall không ném qua Rust được.
   * Bên ghi đĩa hỏng có thể đã mất dữ liệu nên task không được chạy tiếp.
   */
  def failure: Option[Throwable] = refusal

  /** Bên khác trong task thiếu bộ nhớ thì phép sắp xếp đang nghỉ của Rust ghi ra đĩa. */
  override def spill(size: Long, trigger: MemoryConsumer): Long = {
    val before = synchronized(held)
    // Rust tự lo khi chính nó thiếu
    if ((trigger eq this) || before == 0) {
      0L
    } else {
      try spiller(size) catch {
        case NonFatal(e) => logWarning("Engine native không ghi bớt được ra đĩa", e)
      }
      math.max(0L, before - synchronized(held))
    }
  }

  /**
   * Trả về số byte được cấp. Có thể chờ task khác nên không giữ khoá trong lúc xin,
   * để close không bị chặn.
   */
  def reserve(bytes: Long): Long = {
    if (closed || bytes <= 0) {
      return 0L
    }
    val granted = try {
      acquireMemory(bytes)
    } catch {
      case _: InterruptedException =>
        // Giữ cờ ngắt để Spark vẫn thấy task bị huỷ
        Thread.currentThread().interrupt()
        0L
      case e: Throwable =>
        refusal = refusal.orElse(Some(e))
        0L
    }
    synchronized {
      if (closed) {
        giveBack(granted)
        0L
      } else {
        held += granted
        granted
      }
    }
  }

  /** Gọi được cả sau close, khi đó không làm gì. */
  def unreserve(bytes: Long): Unit = synchronized {
    val freed = math.min(bytes, held)
    if (freed > 0) {
      held -= freed
      giveBack(freed)
    }
  }

  /** Trả hết, kể cả phần Rust quên trả. */
  def close(): Unit = synchronized {
    closed = true
    if (held > 0) {
      giveBack(held)
      held = 0L
    }
  }

  private def giveBack(bytes: Long): Unit = {
    if (bytes > 0) {
      try {
        freeMemory(bytes)
      } catch {
        case e: Throwable => logWarning("Không trả được bộ nhớ của engine native", e)
      }
    }
  }

  override def toString: String = "NativeTaskMemory"
}

/** File tạm của một lần chạy, mỗi file một đường dẫn của DiskBlockManager. */
private[nativeengine] class NativeSpillFiles extends Logging {

  private val files = new ArrayBuffer[File]
  private var closed = false

  /** Đường dẫn chưa có file, Rust tự tạo. */
  def newPath(): String = synchronized {
    if (closed) {
      throw new IOException("Lần chạy của engine native đã đóng")
    }
    if (NativeSpillFiles.encryptionEnabled) {
      throw new IOException("Engine native không ghi file tạm khi bật mã hoá đĩa")
    }
    val (_, file) = SparkEnv.get.blockManager.diskBlockManager.createTempLocalBlock()
    files += file
    file.getAbsolutePath
  }

  /** Xoá những file Rust chưa xoá. */
  def close(): Unit = synchronized {
    closed = true
    files.foreach { file =>
      if (file.exists() && !file.delete() && file.exists()) {
        logWarning(log"Không xoá được file tạm ${MDC(PATH, file.getAbsolutePath)}")
      }
    }
    files.clear()
  }
}

private[sql] object NativeSpillFiles {

  /**
   * File tạm của engine không được mã hoá. Lúc lập kế hoạch, toán tử có thể đổ đĩa
   * phải để Spark chạy khi hàm này trả true.
   */
  def encryptionEnabled: Boolean = SparkEnv.get.conf.get(config.IO_ENCRYPTION_ENABLED)
}
