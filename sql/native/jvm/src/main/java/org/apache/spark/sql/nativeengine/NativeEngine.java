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

import java.io.File;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemoryLayout.PathElement;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.google.protobuf.InvalidProtocolBufferException;

import org.apache.spark.internal.LogKeys;
import org.apache.spark.internal.MDC;
import org.apache.spark.internal.SparkLogger;
import org.apache.spark.internal.SparkLoggerFactory;
import org.apache.spark.sql.nativeengine.proto.EngineError;
import org.apache.spark.sql.nativeengine.proto.Metrics;
import org.apache.spark.sql.nativeengine.serde.TimeZoneSerde;

/** Gọi engine Rust qua giao diện C trong engine.h, mỗi JVM chỉ nạp một thư viện. */
final class NativeEngine {

  /** Những gì engine cần hỏi task đang chạy. Có thể được gọi từ mọi luồng. */
  interface TaskHooks {
    boolean isCancelled();

    /** Trả về số byte được cấp, có thể ít hơn số đã xin. */
    long acquireMemory(long bytes);

    void releaseMemory(long bytes);

    /**
     * Đọc length byte từ offset, trên luồng của task. length bằng 0 là engine báo vị trí để
     * Spark đọc tiếp.
     */
    default void readFile(long offset, long length, MemorySegment target) throws IOException {
      throw new IOException("Lần chạy này không đọc file");
    }

    /** Đường dẫn chưa có file cho một file tạm. */
    default String newSpillFile() throws IOException {
      throw new IOException("Lần chạy này không ghi file tạm");
    }

    /**
     * Tính một biểu thức cho cả batch, đối số và kết quả là địa chỉ của ArrowArray. Mã trả về theo
     * engine.h. Chỉ được gọi trên luồng của task.
     */
    default long evaluate(long expression, long arguments, long result) {
      throw new UnsupportedOperationException("Lần chạy này không tính biểu thức của Spark");
    }

    /**
     * Gộp một batch vào bảng nhóm state của hàm gộp, ghi số byte của bảng vào bytes. Mã trả về
     * theo engine.h. Chỉ được gọi trên luồng của task.
     */
    default long updateAggregate(
        long expression, long state, boolean merge, long arguments, MemorySegment bytes) {
      throw new UnsupportedOperationException("Lần chạy này không gộp bằng hàm của Spark");
    }

    /** Lấy vùng đệm hoặc kết quả của các nhóm rồi bỏ bảng nhóm, quy ước như updateAggregate. */
    default long finishAggregate(
        long expression, long state, long groups, boolean evaluate, long result) {
      throw new UnsupportedOperationException("Lần chạy này không gộp bằng hàm của Spark");
    }
  }

  /** Không nạp hoặc không khởi tạo được thư viện. */
  static final class LoadException extends Exception {
    private static final long serialVersionUID = 1L;

    LoadException(String message) {
      super(message);
    }

    LoadException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /** Rust trả về lỗi. */
  static final class EngineException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final EngineError error;

    EngineException(EngineError error) {
      super(describe(error));
      this.error = error;
    }

    EngineError error() {
      return error;
    }
  }

  private static final SparkLogger LOGGER = SparkLoggerFactory.getLogger(NativeEngine.class);

  private static final String LIBRARY_NAME = "spark_native_engine";
  private static final int ABI_VERSION = 8;

  private static final AtomicLong NEXT_TASK = new AtomicLong(1);
  private static final ConcurrentHashMap<Long, TaskHooks> TASKS = new ConcurrentHashMap<>();
  private static final AtomicInteger OPEN_TABLES = new AtomicInteger();

  // Sink luôn được gọi ngay trên luồng đang gọi hàm C, nên ThreadLocal đủ, không cần bảng tra.
  private static final ThreadLocal<byte[]> SINK_BYTES = new ThreadLocal<>();

  // Chỉ đọc ghi trong load, là phương thức synchronized
  private static NativeEngine loaded;

  private final String requestedPath;
  private final Path file;
  private final MethodHandle openFunction;
  private final MethodHandle lastErrorFunction;
  private final MethodHandle metricsFunction;
  private final MethodHandle spillFunction;
  private final MethodHandle closeFunction;
  private final MethodHandle buildTableFunction;
  private final MethodHandle freeTableFunction;

  private NativeEngine(String requestedPath, Path file) throws LoadException {
    this.requestedPath = requestedPath;
    this.file = file;

    Linker linker = Linker.nativeLinker();
    SymbolLookup library = SymbolLookup.libraryLookup(file, Arena.global());
    MethodHandle abiVersion = downcall(linker, library, "spark_engine_abi_version",
      FunctionDescriptor.of(ValueLayout.JAVA_INT));
    MethodHandle init = downcall(linker, library, "spark_engine_init",
      FunctionDescriptor.of(ValueLayout.JAVA_INT,
        ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG));
    openFunction = downcall(linker, library, "spark_engine_open",
      FunctionDescriptor.of(ValueLayout.JAVA_INT,
        ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
        ValueLayout.ADDRESS, ValueLayout.JAVA_LONG));
    FunctionDescriptor read = FunctionDescriptor.of(ValueLayout.JAVA_INT,
      ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG);
    lastErrorFunction = downcall(linker, library, "spark_engine_last_error", read);
    metricsFunction = downcall(linker, library, "spark_engine_metrics", read);
    spillFunction = downcall(linker, library, "spark_engine_spill",
      FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG));
    closeFunction = downcall(linker, library, "spark_engine_close",
      FunctionDescriptor.ofVoid(ValueLayout.JAVA_LONG));
    buildTableFunction = downcall(linker, library, "spark_engine_build_table",
      FunctionDescriptor.of(ValueLayout.JAVA_INT,
        ValueLayout.ADDRESS, ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG, ValueLayout.ADDRESS,
        ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG));
    freeTableFunction = downcall(linker, library, "spark_engine_free_table",
      FunctionDescriptor.ofVoid(ValueLayout.JAVA_LONG));

    checkAbiVersion(abiVersion);
    initialize(init);
  }

  /** Nạp thư viện, path null thì tìm theo java.library.path với tên spark_native_engine. */
  static synchronized NativeEngine load(String path) throws LoadException {
    Path file = locate(path);
    if (loaded != null) {
      if (Objects.equals(path, loaded.requestedPath) || loaded.file.equals(file)) {
        return loaded;
      }
      String other = path != null ? path : "thư viện theo java.library.path";
      throw new LoadException(
        "Đã nạp thư viện native " + loaded.file + ", không thể nạp thêm " + other);
    }
    if (file == null) {
      throw new LoadException("Không tìm thấy " + System.mapLibraryName(LIBRARY_NAME)
        + " trong java.library.path: " + System.getProperty("java.library.path"));
    }
    if (!Files.isRegularFile(file)) {
      throw new LoadException("Không có file thư viện native: " + file);
    }
    // Các struct trong engine.h chỉ không cần padding khi con trỏ dài 8 byte
    if (ValueLayout.ADDRESS.byteSize() != Long.BYTES) {
      throw new LoadException("Thư viện native " + file + " chỉ hỗ trợ JVM 64 bit");
    }
    try {
      loaded = new NativeEngine(path, file);
    } catch (RuntimeException | LinkageError e) {
      throw new LoadException("Không nạp được thư viện native " + file + ": " + e, e);
    }
    return loaded;
  }

  /** Số lần chạy đang mở, để test phát hiện rò rỉ. */
  static int openExecutions() {
    return TASKS.size();
  }

  /** Số bảng băm chưa giải phóng, để test phát hiện rò rỉ. */
  static int openTables() {
    return OPEN_TABLES.get();
  }

  /**
   * Dựng bảng băm từ JoinTable và luồng của bên dựng. Người gọi phải giải phóng handle trả về
   * bằng freeTable một lần, hooks chỉ dùng trong lời gọi này.
   */
  long buildTable(byte[] definition, long inputStream, TaskHooks hooks) {
    long task = NEXT_TASK.getAndIncrement();
    TASKS.put(task, hooks);
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment bytes = arena.allocateFrom(ValueLayout.JAVA_BYTE, definition);
      MemorySegment outHandle = arena.allocate(ValueLayout.JAVA_LONG);

      SINK_BYTES.remove();
      int status;
      try {
        status = (int) buildTableFunction.invokeExact(bytes, (long) definition.length, task,
          MemorySegment.ofAddress(inputStream), outHandle, Ffm.SINK, 0L);
      } catch (Throwable e) {
        throw unchecked(e);
      }
      byte[] error = takeSinkBytes();
      if (status != 0) {
        throw new EngineException(toError(error, "spark_engine_build_table", status));
      }
      OPEN_TABLES.incrementAndGet();
      return outHandle.get(ValueLayout.JAVA_LONG, 0);
    } finally {
      TASKS.remove(task);
    }
  }

  /** Bỏ tham chiếu của JVM tới bảng, lần chạy đang mở vẫn dùng tiếp được. */
  void freeTable(long handle) {
    if (handle == 0) {
      return;
    }
    try {
      freeTableFunction.invokeExact(handle);
    } catch (Throwable e) {
      throw unchecked(e);
    }
    OPEN_TABLES.decrementAndGet();
  }

  /** inputStreams và outputStream là địa chỉ các struct ArrowArrayStream do người gọi cấp phát. */
  Execution open(
      byte[] plan, long[] inputStreams, long partition, TaskHooks hooks, long outputStream) {
    return open(plan, inputStreams, partition, hooks, outputStream, null);
  }

  /** Như trên, split là FileSplit dạng protobuf, null khi kế hoạch không có ParquetScan. */
  Execution open(
      byte[] plan,
      long[] inputStreams,
      long partition,
      TaskHooks hooks,
      long outputStream,
      byte[] split) {
    return open(plan, inputStreams, partition, hooks, outputStream, split, new long[0]);
  }

  /** Như trên, tables là handle các bảng băm mà kế hoạch dùng, theo đúng vị trí. */
  Execution open(
      byte[] plan,
      long[] inputStreams,
      long partition,
      TaskHooks hooks,
      long outputStream,
      byte[] split,
      long[] tables) {
    Objects.requireNonNull(hooks, "hooks");
    long task = NEXT_TASK.getAndIncrement();
    TASKS.put(task, hooks);
    boolean opened = false;
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment planBytes = arena.allocateFrom(ValueLayout.JAVA_BYTE, plan);
      MemorySegment inputs = arena.allocate(ValueLayout.ADDRESS, inputStreams.length);
      for (int i = 0; i < inputStreams.length; i++) {
        inputs.setAtIndex(ValueLayout.ADDRESS, i, MemorySegment.ofAddress(inputStreams[i]));
      }
      MemorySegment info = arena.allocate(Ffm.OPEN_INFO);
      info.set(ValueLayout.ADDRESS, Ffm.PLAN, planBytes);
      info.set(ValueLayout.JAVA_LONG, Ffm.PLAN_LENGTH, plan.length);
      info.set(ValueLayout.ADDRESS, Ffm.INPUTS, inputs);
      info.set(ValueLayout.JAVA_LONG, Ffm.N_INPUTS, inputStreams.length);
      info.set(ValueLayout.JAVA_LONG, Ffm.TASK, task);
      info.set(ValueLayout.JAVA_LONG, Ffm.PARTITION, partition);
      info.set(ValueLayout.ADDRESS, Ffm.SPLIT, split == null
        ? MemorySegment.NULL
        : arena.allocateFrom(ValueLayout.JAVA_BYTE, split));
      info.set(ValueLayout.JAVA_LONG, Ffm.SPLIT_LENGTH, split == null ? 0 : split.length);
      info.set(ValueLayout.ADDRESS, Ffm.TABLES,
        arena.allocateFrom(ValueLayout.JAVA_LONG, tables));
      info.set(ValueLayout.JAVA_LONG, Ffm.N_TABLES, tables.length);
      MemorySegment outHandle = arena.allocate(ValueLayout.JAVA_LONG);

      SINK_BYTES.remove();
      int status;
      try {
        status = (int) openFunction.invokeExact(
          info, outHandle, MemorySegment.ofAddress(outputStream), Ffm.SINK, 0L);
      } catch (Throwable e) {
        throw unchecked(e);
      }
      byte[] error = takeSinkBytes();
      if (status != 0) {
        throw new EngineException(toError(error, "spark_engine_open", status));
      }
      Execution execution = new Execution(task, outHandle.get(ValueLayout.JAVA_LONG, 0));
      opened = true;
      return execution;
    } finally {
      if (!opened) {
        TASKS.remove(task);
      }
    }
  }

  /** Một lần chạy của engine. Các lời gọi trên cùng handle được nối tiếp bằng synchronized. */
  final class Execution implements AutoCloseable {
    private final long task;
    private final long handle;
    private boolean closed;

    private Execution(long task, long handle) {
      this.task = task;
      this.handle = handle;
    }

    synchronized Optional<EngineError> lastError() {
      checkOpen();
      SINK_BYTES.remove();
      int status;
      try {
        status = (int) lastErrorFunction.invokeExact(handle, Ffm.SINK, 0L);
      } catch (Throwable e) {
        throw unchecked(e);
      }
      byte[] bytes = takeSinkBytes();
      if (status == 0 && bytes == null) {
        return Optional.empty();
      }
      return Optional.of(toError(bytes, "spark_engine_last_error", status));
    }

    synchronized Metrics metrics() {
      checkOpen();
      SINK_BYTES.remove();
      int status;
      try {
        status = (int) metricsFunction.invokeExact(handle, Ffm.SINK, 0L);
      } catch (Throwable e) {
        throw unchecked(e);
      }
      byte[] bytes = takeSinkBytes();
      if (status == 0 && bytes != null) {
        try {
          return Metrics.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
          LOGGER.error("Không phân tích được Metrics của engine native", e);
        }
      }
      throw new EngineException(internalError("spark_engine_metrics", status));
    }

    /** Ép engine ghi bớt dữ liệu ra đĩa. Lỗi được luồng đầu ra báo lại ở lần đọc kế tiếp. */
    synchronized void spill(long bytes) {
      if (closed) {
        return;
      }
      try {
        int ignored = (int) spillFunction.invokeExact(handle, bytes);
      } catch (Throwable e) {
        throw unchecked(e);
      }
    }

    @Override
    public synchronized void close() {
      if (closed) {
        return;
      }
      closed = true;
      try {
        closeFunction.invokeExact(handle);
      } catch (Throwable e) {
        throw unchecked(e);
      } finally {
        // Gỡ sau cùng vì engine có thể trả bộ nhớ trong lúc đóng
        TASKS.remove(task);
      }
    }

    private void checkOpen() {
      if (closed) {
        throw new IllegalStateException("Lần chạy của engine native đã đóng");
      }
    }
  }

  private static Path locate(String path) throws LoadException {
    try {
      if (path != null) {
        return Path.of(path).toAbsolutePath().normalize();
      }
      String fileName = System.mapLibraryName(LIBRARY_NAME);
      for (String directory :
          System.getProperty("java.library.path", "").split(File.pathSeparator)) {
        Path candidate = Path.of(directory, fileName).toAbsolutePath().normalize();
        if (Files.isRegularFile(candidate)) {
          return candidate;
        }
      }
      return null;
    } catch (InvalidPathException e) {
      throw new LoadException("Đường dẫn thư viện native không hợp lệ: " + e.getMessage(), e);
    }
  }

  private MethodHandle downcall(
      Linker linker, SymbolLookup library, String name, FunctionDescriptor descriptor)
      throws LoadException {
    MemorySegment symbol = library.find(name).orElseThrow(
      () -> new LoadException("Thư viện native " + file + " thiếu hàm " + name));
    return linker.downcallHandle(symbol, descriptor);
  }

  private void checkAbiVersion(MethodHandle abiVersion) throws LoadException {
    int version;
    try {
      version = (int) abiVersion.invokeExact();
    } catch (Throwable e) {
      throw unchecked(e);
    }
    if (version != ABI_VERSION) {
      throw new LoadException("Thư viện native " + file + " có phiên bản ABI " + version
        + ", cần phiên bản " + ABI_VERSION);
    }
  }

  private void initialize(MethodHandle init) throws LoadException {
    SINK_BYTES.remove();
    int status;
    try {
      status = (int) init.invokeExact(Ffm.HOST, Ffm.SINK, 0L);
    } catch (Throwable e) {
      throw unchecked(e);
    }
    byte[] error = takeSinkBytes();
    if (status != 0) {
      EngineException cause = new EngineException(toError(error, "spark_engine_init", status));
      throw new LoadException("Không khởi tạo được thư viện native " + file + ": "
        + cause.getMessage(), cause);
    }
  }

  private static byte[] takeSinkBytes() {
    byte[] bytes = SINK_BYTES.get();
    SINK_BYTES.remove();
    return bytes;
  }

  /** Đọc EngineError từ sink, nếu không đọc được thì tạo lỗi internal. */
  private static EngineError toError(byte[] bytes, String function, int status) {
    if (bytes != null) {
      try {
        EngineError error = EngineError.parseFrom(bytes);
        if (error.getKindCase() != EngineError.KindCase.KIND_NOT_SET) {
          return error;
        }
      } catch (InvalidProtocolBufferException e) {
        LOGGER.error("Không phân tích được EngineError của engine native", e);
      }
    }
    return internalError(function, status);
  }

  private static EngineError internalError(String function, int status) {
    return EngineError.newBuilder()
      .setInternal("Hàm " + function + " trả mã " + status + " mà không có dữ liệu hợp lệ")
      .build();
  }

  private static String describe(EngineError error) {
    String detail = switch (error.getKindCase()) {
      case INTERNAL -> ": " + error.getInternal();
      case UNSUPPORTED_FILE -> ": " + error.getUnsupportedFile();
      case FILE -> ": " + error.getFile();
      default -> "";
    };
    return "Engine native báo lỗi " + error.getKindCase() + detail;
  }

  private static RuntimeException unchecked(Throwable e) {
    if (e instanceof RuntimeException runtime) {
      return runtime;
    }
    if (e instanceof Error error) {
      throw error;
    }
    return new IllegalStateException(e);
  }

  // Các hàm dưới đây được Rust gọi. Ngoại lệ lọt qua upcall làm sập JVM nên phải bắt Throwable.

  private static int isCancelled(long task) {
    try {
      TaskHooks hooks = TASKS.get(task);
      return hooks == null || hooks.isCancelled() ? 1 : 0;
    } catch (Throwable e) {
      logFailure("is_cancelled", e);
      return 1;
    }
  }

  private static long acquireMemory(long task, long bytes) {
    try {
      TaskHooks hooks = TASKS.get(task);
      return hooks == null ? 0 : hooks.acquireMemory(bytes);
    } catch (Throwable e) {
      logFailure("acquire_memory", e);
      return 0;
    }
  }

  private static void releaseMemory(long task, long bytes) {
    try {
      TaskHooks hooks = TASKS.get(task);
      if (hooks != null) {
        hooks.releaseMemory(bytes);
      }
    } catch (Throwable e) {
      logFailure("release_memory", e);
    }
  }

  private static int readFile(long task, long offset, long length, MemorySegment buffer) {
    try {
      TaskHooks hooks = TASKS.get(task);
      if (hooks == null) {
        return 1;
      }
      // Con trỏ của mảng rỗng có thể không hợp lệ nên không đưa ra ngoài
      hooks.readFile(
          offset, length, length == 0 ? MemorySegment.NULL : buffer.reinterpret(length));
      return 0;
    } catch (Throwable e) {
      // Hooks giữ ngoại lệ này để ném sau hoặc để Spark đọc lại file, nên không phải lỗi nặng
      LOGGER.debug("Engine native không đọc được file", e);
      return 1;
    }
  }

  private static long spillFile(long task, MemorySegment buffer, long capacity) {
    try {
      TaskHooks hooks = TASKS.get(task);
      if (hooks == null) {
        return -1;
      }
      byte[] path = hooks.newSpillFile().getBytes(StandardCharsets.UTF_8);
      if (path.length > capacity) {
        return -2;
      }
      MemorySegment.copy(
        path, 0, buffer.reinterpret(capacity), ValueLayout.JAVA_BYTE, 0, path.length);
      return path.length;
    } catch (Throwable e) {
      logFailure("spill_file", e);
      return -1;
    }
  }

  private static long evaluate(
      long task, long expression, MemorySegment arguments, MemorySegment result) {
    try {
      TaskHooks hooks = TASKS.get(task);
      return hooks == null
        ? -2
        : hooks.evaluate(expression, arguments.address(), result.address());
    } catch (Throwable e) {
      logFailure("evaluate", e);
      return -2;
    }
  }

  private static long aggregateUpdate(
      long task,
      long expression,
      long state,
      int merge,
      MemorySegment arguments,
      MemorySegment bytes) {
    try {
      TaskHooks hooks = TASKS.get(task);
      return hooks == null
        ? -2
        : hooks.updateAggregate(expression, state, merge != 0, arguments.address(),
          bytes.reinterpret(Long.BYTES));
    } catch (Throwable e) {
      logFailure("aggregate_update", e);
      return -2;
    }
  }

  private static long aggregateFinish(
      long task, long expression, long state, long groups, int evaluate, MemorySegment result) {
    try {
      TaskHooks hooks = TASKS.get(task);
      return hooks == null
        ? -2
        : hooks.finishAggregate(expression, state, groups, evaluate != 0, result.address());
    } catch (Throwable e) {
      logFailure("aggregate_finish", e);
      return -2;
    }
  }

  private static long timeZone(
      MemorySegment name, long length, MemorySegment buffer, long capacity) {
    try {
      byte[] rules;
      try {
        String id = new String(copy(name, length), StandardCharsets.UTF_8);
        rules = TimeZoneSerde.rules(id).toByteArray();
      } catch (DateTimeException e) {
        return -1;
      }
      if (rules.length <= capacity) {
        MemorySegment.copy(
          rules, 0, buffer.reinterpret(capacity), ValueLayout.JAVA_BYTE, 0, rules.length);
      }
      return rules.length;
    } catch (Throwable e) {
      logFailure("time_zone", e);
      return -2;
    }
  }

  private static void log(int level, MemorySegment message, long length) {
    try {
      String text = new String(copy(message, length), StandardCharsets.UTF_8);
      // Số mức khớp với SPARK_ENGINE_LOG_* trong engine.h
      switch (level) {
        case 1 -> LOGGER.error("Engine native: {}", MDC.of(LogKeys.MESSAGE, text));
        case 2 -> LOGGER.warn("Engine native: {}", MDC.of(LogKeys.MESSAGE, text));
        case 4 -> LOGGER.debug("Engine native: {}", text);
        default -> LOGGER.info("Engine native: {}", MDC.of(LogKeys.MESSAGE, text));
      }
    } catch (Throwable e) {
      logFailure("log", e);
    }
  }

  private static void sink(long arg, MemorySegment data, long length) {
    try {
      SINK_BYTES.set(copy(data, length));
    } catch (Throwable e) {
      // Bên gọi sẽ thấy sink rỗng và báo lỗi internal
      logFailure("sink", e);
    }
  }

  private static byte[] copy(MemorySegment data, long length) {
    // Con trỏ của mảng rỗng có thể không hợp lệ nên không đọc
    return length == 0
      ? new byte[0]
      : data.reinterpret(length).toArray(ValueLayout.JAVA_BYTE);
  }

  private static void logFailure(String callback, Throwable e) {
    try {
      LOGGER.error("Hàm {} mà engine native gọi bị lỗi", e,
        MDC.of(LogKeys.FUNCTION_NAME, callback));
    } catch (Throwable ignored) {
      // Không còn cách báo lỗi mà vẫn an toàn
    }
  }

  /** Layout và upcall stub, tạo một lần khi cần và sống tới khi JVM thoát. */
  private static final class Ffm {
    static final StructLayout HOST_LAYOUT = MemoryLayout.structLayout(
      ValueLayout.ADDRESS.withName("is_cancelled"),
      ValueLayout.ADDRESS.withName("acquire_memory"),
      ValueLayout.ADDRESS.withName("release_memory"),
      ValueLayout.ADDRESS.withName("log"),
      ValueLayout.ADDRESS.withName("read_file"),
      ValueLayout.ADDRESS.withName("time_zone"),
      ValueLayout.ADDRESS.withName("spill_file"),
      ValueLayout.ADDRESS.withName("evaluate"),
      ValueLayout.ADDRESS.withName("aggregate_update"),
      ValueLayout.ADDRESS.withName("aggregate_finish"));

    // structLayout không tự chèn padding và báo lỗi nếu thành viên bị lệch hàng
    static final StructLayout OPEN_INFO = MemoryLayout.structLayout(
      ValueLayout.ADDRESS.withName("plan"),
      ValueLayout.JAVA_LONG.withName("plan_length"),
      ValueLayout.ADDRESS.withName("inputs"),
      ValueLayout.JAVA_LONG.withName("n_inputs"),
      ValueLayout.JAVA_LONG.withName("task"),
      ValueLayout.JAVA_LONG.withName("partition"),
      ValueLayout.ADDRESS.withName("split"),
      ValueLayout.JAVA_LONG.withName("split_length"),
      ValueLayout.ADDRESS.withName("tables"),
      ValueLayout.JAVA_LONG.withName("n_tables"));

    static final long PLAN = offset(OPEN_INFO, "plan");
    static final long PLAN_LENGTH = offset(OPEN_INFO, "plan_length");
    static final long INPUTS = offset(OPEN_INFO, "inputs");
    static final long N_INPUTS = offset(OPEN_INFO, "n_inputs");
    static final long TASK = offset(OPEN_INFO, "task");
    static final long PARTITION = offset(OPEN_INFO, "partition");
    static final long SPLIT = offset(OPEN_INFO, "split");
    static final long SPLIT_LENGTH = offset(OPEN_INFO, "split_length");
    static final long TABLES = offset(OPEN_INFO, "tables");
    static final long N_TABLES = offset(OPEN_INFO, "n_tables");

    static final MemorySegment SINK = upcall("sink",
      MethodType.methodType(void.class, long.class, MemorySegment.class, long.class),
      FunctionDescriptor.ofVoid(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG));

    static final MemorySegment HOST = host();

    private static long offset(StructLayout layout, String member) {
      return layout.byteOffset(PathElement.groupElement(member));
    }

    private static MemorySegment host() {
      MemorySegment host = Arena.global().allocate(HOST_LAYOUT);
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "is_cancelled"), upcall("isCancelled",
        MethodType.methodType(int.class, long.class),
        FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "acquire_memory"), upcall("acquireMemory",
        MethodType.methodType(long.class, long.class, long.class),
        FunctionDescriptor.of(
          ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "release_memory"), upcall("releaseMemory",
        MethodType.methodType(void.class, long.class, long.class),
        FunctionDescriptor.ofVoid(ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "log"), upcall("log",
        MethodType.methodType(void.class, int.class, MemorySegment.class, long.class),
        FunctionDescriptor.ofVoid(
          ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "read_file"), upcall("readFile",
        MethodType.methodType(
          int.class, long.class, long.class, long.class, MemorySegment.class),
        FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG,
          ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG, ValueLayout.ADDRESS)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "spill_file"), upcall("spillFile",
        MethodType.methodType(long.class, long.class, MemorySegment.class, long.class),
        FunctionDescriptor.of(ValueLayout.JAVA_LONG,
          ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "evaluate"), upcall("evaluate",
        MethodType.methodType(
          long.class, long.class, long.class, MemorySegment.class, MemorySegment.class),
        FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG,
          ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.ADDRESS)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "aggregate_update"),
        upcall("aggregateUpdate",
          MethodType.methodType(long.class, long.class, long.class, long.class, int.class,
            MemorySegment.class, MemorySegment.class),
          FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG,
            ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG, ValueLayout.JAVA_INT,
            ValueLayout.ADDRESS, ValueLayout.ADDRESS)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "aggregate_finish"),
        upcall("aggregateFinish",
          MethodType.methodType(long.class, long.class, long.class, long.class, long.class,
            int.class, MemorySegment.class),
          FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG,
            ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG,
            ValueLayout.JAVA_INT, ValueLayout.ADDRESS)));
      host.set(ValueLayout.ADDRESS, offset(HOST_LAYOUT, "time_zone"), upcall("timeZone",
        MethodType.methodType(
          long.class, MemorySegment.class, long.class, MemorySegment.class, long.class),
        FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS,
          ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG)));
      return host;
    }

    private static MemorySegment upcall(
        String method, MethodType type, FunctionDescriptor descriptor) {
      try {
        MethodHandle target = MethodHandles.lookup().findStatic(NativeEngine.class, method, type);
        return Linker.nativeLinker().upcallStub(target, descriptor, Arena.global());
      } catch (NoSuchMethodException | IllegalAccessException e) {
        throw new IllegalStateException(e);
      }
    }
  }
}
