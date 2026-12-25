/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Giao diện C giữa Spark và engine Rust. JVM gọi bằng java.lang.foreign, cần Java 22 trở lên.
 *
 * Module JVM và thư viện native luôn đóng gói cùng nhau, nên giao diện này không hứa tương thích
 * giữa các phiên bản. JVM kiểm tra spark_engine_abi_version trước mọi lời gọi khác.
 *
 * Trình tự
 * - Mỗi JVM gọi spark_engine_init đúng một lần.
 * - Mỗi task gọi spark_engine_open, đọc hết hoặc đọc dở luồng đầu ra, rồi giải phóng luồng
 *   và gọi spark_engine_close. Hai việc cuối làm theo thứ tự nào cũng được.
 *
 * Lỗi
 * - Hàm trả về int32_t: 0 là thành công, khác 0 là lỗi.
 * - init và open gửi EngineError dạng protobuf vào error_sink khi lỗi.
 * - Khi luồng đầu ra báo lỗi, JVM gọi spark_engine_last_error để lấy EngineError.
 * - Panic của Rust không được vượt qua giao diện này, mà đổi thành EngineError.internal.
 * - Sau khi luồng đã báo lỗi, mọi lần gọi get_next tiếp theo đều trả về lỗi.
 *
 * Luồng xử lý
 * - get_next của luồng đầu ra chạy trên luồng của task. Các luồng đầu vào cũng chỉ được đọc trên
 *   chính luồng đó, vì phía JVM cần TaskContext.
 * - Các hàm trong SparkEngineHost gọi được từ mọi luồng.
 * - Mọi lời gọi trên cùng một handle đều nối tiếp nhau.
 *
 * Bộ nhớ
 * - Con trỏ JVM truyền vào chỉ có hiệu lực trong lúc gọi, trừ SparkEngineHost.
 * - Mảng Arrow đầu ra phải có offset 0 ở mọi cấp, vì Arrow Java bỏ qua offset.
 * - Cột STRING đi qua giao diện với định dạng Arrow utf8, nhưng byte có thể không hợp lệ UTF-8.
 */
#ifndef SPARK_NATIVE_ENGINE_H
#define SPARK_NATIVE_ENGINE_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define SPARK_ENGINE_ABI_VERSION 1

/* Định nghĩa theo Arrow C Stream Interface. */
struct ArrowArrayStream;

/* Nhận một mảng byte và chép lại ngay. arg là giá trị JVM truyền kèm. */
typedef void (*SparkEngineSink)(int64_t arg, const uint8_t* data, int64_t length);

#define SPARK_ENGINE_LOG_ERROR 1
#define SPARK_ENGINE_LOG_WARN 2
#define SPARK_ENGINE_LOG_INFO 3
#define SPARK_ENGINE_LOG_DEBUG 4

/* Các hàm JVM cung cấp. Struct và các hàm sống tới khi JVM thoát. */
typedef struct SparkEngineHost {
  /* Trả về 1 nếu task đã bị huỷ, ngược lại là 0. */
  int32_t (*is_cancelled)(int64_t task);
  /* Xin bộ nhớ từ TaskMemoryManager. Trả về số byte được cấp, có thể ít hơn số đã xin. */
  int64_t (*acquire_memory)(int64_t task, int64_t bytes);
  /* Trả lại bộ nhớ đã được cấp. */
  void (*release_memory)(int64_t task, int64_t bytes);
  /* Ghi log theo mức SPARK_ENGINE_LOG_*. message là UTF-8, không có byte 0 ở cuối. */
  void (*log)(int32_t level, const uint8_t* message, int64_t length);
} SparkEngineHost;

typedef struct SparkEngineOpenInfo {
  /* PlanFragment dạng protobuf. */
  const uint8_t* plan;
  int64_t plan_length;
  /*
   * Các luồng đầu vào. Rust chuyển quyền sở hữu bằng cách đặt release thành NULL. JVM giải phóng
   * những luồng còn release khác NULL sau khi open trả về, kể cả khi open lỗi.
   */
  struct ArrowArrayStream** inputs;
  int64_t n_inputs;
  /* Mã task, Rust chỉ dùng để truyền lại cho SparkEngineHost. */
  int64_t task;
  /* Số thứ tự partition. */
  int64_t partition;
} SparkEngineOpenInfo;

int32_t spark_engine_abi_version(void);

int32_t spark_engine_init(
    const SparkEngineHost* host, SparkEngineSink error_sink, int64_t error_arg);

/* Khi thành công, ghi handle vào out_handle và khởi tạo luồng đầu ra ở out_stream. */
int32_t spark_engine_open(
    const SparkEngineOpenInfo* info,
    int64_t* out_handle,
    struct ArrowArrayStream* out_stream,
    SparkEngineSink error_sink,
    int64_t error_arg);

/* Gửi EngineError của lần lỗi gần nhất. Không gọi sink nếu chưa có lỗi. */
int32_t spark_engine_last_error(int64_t handle, SparkEngineSink sink, int64_t arg);

/* Gửi Metrics tính tới thời điểm gọi. */
int32_t spark_engine_metrics(int64_t handle, SparkEngineSink sink, int64_t arg);

/* Giải phóng handle, gọi đúng một lần. Gọi được khi luồng đầu ra còn hoặc đã giải phóng. */
void spark_engine_close(int64_t handle);

#ifdef __cplusplus
}
#endif

#endif /* SPARK_NATIVE_ENGINE_H */
