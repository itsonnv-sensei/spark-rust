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
 * - Bảng băm của phép nối dựng bằng spark_engine_build_table, dùng chung cho nhiều lần chạy và
 *   nhiều luồng, rồi giải phóng bằng spark_engine_free_table.
 *
 * Lỗi
 * - Hàm trả về int32_t: 0 là thành công, khác 0 là lỗi.
 * - init, open và build_table gửi EngineError dạng protobuf vào error_sink khi lỗi.
 * - Khi luồng đầu ra báo lỗi, JVM gọi spark_engine_last_error để lấy EngineError.
 * - Panic của Rust không được vượt qua giao diện này, mà đổi thành EngineError.internal.
 * - Sau khi luồng đã báo lỗi, mọi lần gọi get_next tiếp theo đều trả về lỗi.
 *
 * Luồng xử lý
 * - get_next của luồng đầu ra chạy trên luồng của task. Các luồng đầu vào cũng chỉ được đọc trên
 *   chính luồng đó, vì phía JVM cần TaskContext.
 * - Các hàm trong SparkEngineHost gọi được từ mọi luồng, trừ read_file, evaluate và hai hàm
 *   aggregate chỉ được gọi trên luồng của task.
 * - Mọi lời gọi trên cùng một handle đều nối tiếp nhau. Riêng spark_engine_spill gọi được ngay
 *   trong lúc get_next của handle đó đang chờ JVM, trên cùng luồng.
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

#define SPARK_ENGINE_ABI_VERSION 8

/* Định nghĩa theo Arrow C Stream Interface. */
struct ArrowArrayStream;
/* Định nghĩa theo Arrow C Data Interface. */
struct ArrowArray;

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
  /*
   * Đọc đúng length byte từ vị trí offset của file trong split vào buffer. Trả về 0 khi thành
   * công. Khi lỗi, JVM giữ lại ngoại lệ gốc và trả về số khác 0.
   *
   * length bằng 0 không đọc gì: đó là lúc TextScan gặp dòng khó và báo rằng luồng đọc nốt của
   * Spark phải bắt đầu từ dòng đứng ngay sau dòng chứa byte offset.
   */
  int32_t (*read_file)(int64_t task, int64_t offset, int64_t length, uint8_t* buffer);
  /*
   * Ghi TimeZoneRules dạng protobuf của một tên múi giờ vào buffer. name là UTF-8. Trả về số byte
   * của kết quả, nếu lớn hơn capacity thì chưa ghi gì. Trả về -1 khi Spark không nhận tên này,
   * -2 khi có lỗi khác.
   */
  int64_t (*time_zone)(const uint8_t* name, int64_t length, uint8_t* buffer, int64_t capacity);
  /*
   * Ghi đường dẫn UTF-8 của một file tạm chưa tồn tại vào buffer và trả về số byte. Trả về -1 khi
   * lỗi, -2 khi buffer không đủ. JVM xoá file còn sót khi lần chạy đóng.
   */
  int64_t (*spill_file)(int64_t task, uint8_t* buffer, int64_t capacity);
  /*
   * Tính một biểu thức của Spark cho cả batch. arguments là struct có mỗi trường một cột đối số,
   * JVM nhận quyền sở hữu. JVM ghi struct một cột vào result đang trống. Kiểu của các cột do hai
   * bên cùng biết từ kế hoạch. Trả về -1 khi xong, vị trí dòng lỗi đầu tiên khi biểu thức báo
   * lỗi, -2 khi có lỗi khác, -3 khi kết quả quá lớn. JVM giữ lại ngoại lệ gốc.
   */
  int64_t (*evaluate)(
      int64_t task, int64_t expression, struct ArrowArray* arguments, struct ArrowArray* result);
  /*
   * Gộp một batch vào bảng nhóm state của hàm gộp expression, JVM tự tạo bảng khi gặp state mới.
   * Cột đầu của arguments là số thứ tự nhóm kiểu INT, sau đó là các cột hàm đọc, hoặc một cột
   * vùng đệm BINARY khi merge khác 0. JVM nhận quyền sở hữu arguments. Ghi số byte ước lượng của
   * cả bảng vào bytes. Mã trả về như evaluate.
   */
  int64_t (*aggregate_update)(
      int64_t task, int64_t expression, int64_t state, int32_t merge,
      struct ArrowArray* arguments, int64_t* bytes);
  /*
   * Ghi groups nhóm đầu tiên của bảng state thành struct một cột vào result đang trống, rồi bỏ
   * bảng. Cột là kết quả của hàm khi evaluate khác 0, ngược lại là vùng đệm BINARY. Mã trả về như
   * evaluate, vị trí lỗi là số thứ tự nhóm.
   */
  int64_t (*aggregate_finish)(
      int64_t task, int64_t expression, int64_t state, int64_t groups, int32_t evaluate,
      struct ArrowArray* result);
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
  /* FileSplit dạng protobuf, NULL khi kế hoạch không có ParquetScan. */
  const uint8_t* split;
  int64_t split_length;
  /*
   * Handle các bảng băm, theo thứ tự HashJoin.table của kế hoạch. Rust giữ thêm một tham chiếu
   * tới bảng trong suốt lần chạy, nên JVM được giải phóng bảng ngay sau khi open trả về.
   */
  const int64_t* tables;
  int64_t n_tables;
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

/*
 * Ghi dữ liệu mà các phép sắp xếp đang nghỉ giữ trong bộ nhớ ra đĩa tới khi trả đủ `bytes`, qua
 * release_memory. Trả đủ hay không đều là thành công. Khi lỗi, get_next kế tiếp báo lại lỗi đó.
 */
int32_t spark_engine_spill(int64_t handle, int64_t bytes);

/* Giải phóng handle, gọi đúng một lần. Gọi được khi luồng đầu ra còn hoặc đã giải phóng. */
void spark_engine_close(int64_t handle);

/*
 * Đọc hết input và dựng bảng băm chỉ đọc theo definition (JoinTable dạng protobuf). Bảng dùng
 * được từ nhiều luồng cùng lúc. Quyền sở hữu input và cách báo lỗi giống spark_engine_open, lỗi
 * đọc input là EngineError.input ở vị trí 0. Chạy trên luồng của task. `task` là mã truyền lại
 * cho các hàm của SparkEngineHost, chỉ dùng trong lời gọi này.
 */
int32_t spark_engine_build_table(
    const uint8_t* definition,
    int64_t definition_length,
    int64_t task,
    struct ArrowArrayStream* input,
    int64_t* out_handle,
    SparkEngineSink error_sink,
    int64_t error_arg);

/* Giải phóng bảng, gọi đúng một lần. Gọi được từ mọi luồng. */
void spark_engine_free_table(int64_t handle);

#ifdef __cplusplus
}
#endif

#endif /* SPARK_NATIVE_ENGINE_H */
