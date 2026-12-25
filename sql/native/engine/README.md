<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Engine Rust cho Spark SQL

Engine chạy một phần câu truy vấn của Spark bằng Rust, trên Arrow và DataFusion. Spark vẫn phân tích, tối ưu và lập lịch câu truy vấn. Phần nào engine chưa hỗ trợ thì Spark chạy như cũ.

**Trạng thái:** thử nghiệm, chưa dùng cho production.

- Chạy được bằng Rust: `Project` và `Filter`, gồm số học trên số nguyên và số thực, so sánh, `AND`, `OR`, `NOT`, `IN`, `COALESCE`, `IF`, `CASE` và `CAST` giữa các kiểu số, BOOLEAN. Danh sách đầy đủ ở [HO_TRO.md](../jvm/HO_TRO.md).
- Đọc file, `JOIN`, `GROUP BY`, sắp xếp, tính toán trên DECIMAL, hàm chuỗi và hàm ngày giờ vẫn do Spark chạy.
- Dữ liệu phải đổi từ dòng sang cột rồi đổi ngược lại, nên chưa có lợi về tốc độ. Bước này nhằm cho kết quả và lỗi giống hệt Spark.

## Thư mục

| Đường dẫn | Nội dung |
|---|---|
| `../proto/engine.proto` | Kế hoạch và lỗi trao đổi giữa JVM và Rust |
| `include/engine.h` | Giao diện C mà thư viện Rust cung cấp |
| `src/` | Mã Rust của engine |
| `../jvm/` | Phần JVM: chọn toán tử, gửi kế hoạch, nhận kết quả |
| `../jvm/HO_TRO.md` | Kiểu, toán tử và biểu thức được hỗ trợ, thứ tự tính, cách báo lỗi |
| `../rust/` | SDK cho nguồn dữ liệu native, độc lập với engine |

## Cần cài trước

- Rust 1.88 trở lên.
- JDK 25 để biên dịch và test phần JVM. Khi chạy thật cần Java 22 trở lên, vì engine dùng `java.lang.foreign`. Với Java cũ hơn, câu truy vấn chạy hoàn toàn bằng Spark.
- Maven 3.9. Không cần cài `protoc`.

## Build và test

Phần Rust, chạy trong `sql/native/engine`:

```bash
cargo test --locked -j2
cargo clippy --locked -j2 --all-targets -- -D warnings
cargo build --locked -j2
```

Lệnh cuối tạo `target/debug/libspark_native_engine.so`, là thư viện mà test JVM sẽ nạp. Sửa mã Rust xong phải chạy lại lệnh này trước khi test JVM.

Phần JVM, chạy trong `sql/native/jvm`:

```bash
export JAVA_HOME=/usr/lib/jvm/java-25-openjdk-amd64
MAVEN_OPTS="-Xmx2g -Xss8m" mvn test
```

Muốn dùng thư viện ở chỗ khác thì thêm `-Dnative.library.path=<đường dẫn tuyệt đối>`.

Module JVM dùng bản Spark 5.0.0-SNAPSHOT dựng sẵn của Apache, nên không phải build cả Spark. Bản này được tải một lần rồi giữ nguyên trong `~/.m2`.

Biên dịch Rust lần đầu với một luồng mất khoảng 3 phút và 1,2 GB RAM. Toàn bộ test JVM mất khoảng 4 phút và 2,7 GB RAM. Chạy riêng một bộ bằng `mvn test -Dsuites=org.apache.spark.sql.nativeengine.CastSuite`.

## Bật engine

| Cấu hình | Giá trị |
|---|---|
| `spark.sql.extensions` | `org.apache.spark.sql.nativeengine.NativeEngineExtensions` |
| `spark.sql.nativeEngine.libraryPath` | Đường dẫn tuyệt đối tới file `.so`, giống nhau trên mọi máy. Không đặt thì tìm theo `java.library.path` |
| `spark.sql.nativeEngine.enabled` | Mặc định `true`. Đặt `false` để tắt trong một phiên |

JVM của driver và executor cần thêm tham số `--enable-native-access=ALL-UNNAMED`.

Dùng `explain` để biết phần nào chạy bằng Rust: các toán tử đó có tên bắt đầu bằng `Native`, ví dụ `NativeProjectFilter`.
