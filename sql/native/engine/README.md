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

**Trạng thái:** mới có định dạng kế hoạch, giao diện C và khung test. Chưa có toán tử nào chạy bằng Rust.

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
- JDK 25 để chạy engine, vì engine dùng `java.lang.foreign`. JDK 21 đủ để biên dịch phần Scala hiện có.
- Maven 3.9. Không cần cài `protoc`.

## Build và test

Phần Rust, chạy trong `sql/native/engine`:

```bash
cargo test --locked -j2
cargo clippy --locked -j2 --all-targets -- -D warnings
```

Phần JVM, chạy trong `sql/native/jvm`:

```bash
MAVEN_OPTS="-Xmx2g -Xss8m" mvn test
```

Module JVM dùng bản Spark 5.0.0-SNAPSHOT dựng sẵn của Apache, nên không phải build cả Spark. Bản này được tải một lần rồi giữ nguyên trong `~/.m2`.

Biên dịch lần đầu với một luồng mất khoảng 3 phút và 1,2 GB RAM trên máy 12 luồng.
