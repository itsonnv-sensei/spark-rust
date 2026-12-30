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

Chạy được bằng Rust, chi tiết và điều kiện ở [HO_TRO.md](../jvm/HO_TRO.md):

- Đọc Parquet kể cả cột lồng nhau, bỏ qua row group và trang không khớp điều kiện lọc.
- Đọc ORC, có bỏ qua stripe và nhóm dòng không khớp điều kiện lọc.
- Đọc Avro, TEXT, JSON và CSV, kể cả `multiLine`, `wholetext`, bảng mã khác UTF-8 và file nén.
- Đọc ngày giờ mà Spark 2 và Hive ghi theo lịch cũ trong Parquet, ORC và Avro.
- Ghi Parquet, kể cả chia partition động, chia bucket và cột ARRAY, MAP, STRUCT.
- Ghi ORC, Avro, TEXT, JSON và CSV.
- `Filter`, `Project`, `UNION ALL`, `ROLLUP`, `CUBE`, `GROUPING SETS`, `LATERAL VIEW explode`, `TABLESAMPLE`, `range`.
- `GROUP BY` ở mọi bước, từ gộp từng phần tới kết quả cuối, có ghi tạm ra đĩa khi thiếu bộ nhớ. Gồm cả `collect_list`, `collect_set`, `listagg`, `percentile`, `approx_count_distinct`.
- `JOIN`: broadcast hash join, sort merge join, shuffled hash join, broadcast nested loop join, tích Descartes và `ASOF JOIN`.
- Phần tính toán của truy vấn streaming, xem mục 19 của HO_TRO.md.
- `ORDER BY`, `SORT BY`, `LIMIT`, hàm cửa sổ với mọi khung `ROWS`, `RANGE`, và `session_window`.
- Chia lại dữ liệu giữa các stage theo dạng cột.
- Xin bộ nhớ qua bộ quản lý bộ nhớ của Spark, thiếu thì ghi tạm ra đĩa.
- Số học trên số nguyên, số thực và DECIMAL, so sánh, `CASE`, `CAST`, hàm số, hàm chuỗi, hàm ngày giờ, biểu thức chính quy, JSON, CSV, XML, hàm trên ARRAY, MAP và STRUCT, kiểu INTERVAL, TIME, VARIANT, CHAR, VARCHAR và chuỗi có collation.

Hàm chưa có bản Rust và UDF viết bằng Scala, Java được gửi về cho JVM tính theo lô, phần còn lại của toán tử vẫn chạy bằng Rust. UDAF và các sketch cũng vậy, trong `GROUP BY` lẫn hàm cửa sổ: engine chia nhóm, JVM giữ vùng đệm của từng nhóm.

Vẫn do Spark chạy: gom nhóm và sắp xếp theo collation ngôn ngữ của ICU, UDF viết bằng Python, đọc ghi trạng thái của truy vấn streaming.

**Tốc độ:** đo trên một máy, 5 triệu dòng Parquet, riêng CSV, JSON, Avro và ORC là 1 triệu dòng, 46 câu truy vấn, mỗi câu lấy trung vị của 5 lần chạy. Số dưới 1 là nhanh hơn Spark.

| Loại câu | Thời gian so với Spark |
|---|---|
| `from_json` | 0,27 |
| `GROUP BY`, `count(distinct)` | 0,32 đến 0,67 |
| Đọc CSV | 0,34 đến 0,36 |
| Ghi Parquet | 0,45 đến 0,55 |
| Đọc JSON, kể cả nén gzip | 0,46 đến 0,48 |
| Biểu thức chính quy, ngày giờ, chuỗi, DECIMAL, hàm trên mảng | 0,45 đến 0,74 |
| Khử trùng bằng `row_number`, `sum` theo cửa sổ | 0,62 đến 0,65 |
| `JOIN` | 0,62 đến 0,98 |
| Đọc file Parquet và ORC, lọc, số học đơn giản, `CASE`, `ORDER BY`, `explode`, VARIANT | 0,80 đến 0,97 |
| Tính rồi cộng gộp một dòng, đọc file rồi chia lại dữ liệu, `ORDER BY` kèm `LIMIT`, đọc Avro | 1,02 đến 1,07 |
| Hàm viết bằng Scala do JVM tính, phần còn lại bằng Rust | 0,85 đến 1,14 |
| Câu chỉ mất vài chục mili giây | 1,27 đến 1,48, vì mỗi câu tốn thêm khoảng 5 đến 20 ms |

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

Biên dịch Rust lần đầu với một luồng mất khoảng 3 phút và 1,2 GB RAM. Toàn bộ test JVM mất khoảng 45 phút và 3 GB RAM. Máy ít RAM thì chạy từng nhóm, ví dụ `mvn test -Dsuites=org.apache.spark.sql.nativeengine.CastSuite`, nhiều bộ cách nhau bằng dấu phẩy.

`FunctionExampleSuite` chạy câu ví dụ trong tài liệu của mọi hàm có sẵn, trừ hàm cho kết quả ngẫu nhiên hoặc cần thư viện ngoài, rồi ghi hàm nào còn do Spark tính vào `target/function-coverage.txt`. Hiện 479 trong 574 hàm chạy trọn mọi ví dụ bằng Rust.

`SqlFileSuite` chạy các file SQL có sẵn trong `sql/core/src/test/resources/sql-tests` khi bật engine, rồi so với file kết quả chuẩn của Spark. Mặc định bộ này không chạy file nào. Chọn file bằng biểu thức chính quy khớp từ đầu tên:

```bash
mvn test -Dsuites=org.apache.spark.sql.nativeengine.SqlFileSuite -Dnative.sql.files='typeCoercion/'
```

## Bật engine

| Cấu hình | Giá trị |
|---|---|
| `spark.sql.extensions` | `org.apache.spark.sql.nativeengine.NativeEngineExtensions` |
| `spark.sql.nativeEngine.libraryPath` | Đường dẫn tuyệt đối tới file `.so`, giống nhau trên mọi máy. Không đặt thì tìm theo `java.library.path` |
| `spark.sql.nativeEngine.enabled` | Mặc định `true`. Đặt `false` để tắt trong một phiên |
| `spark.sql.nativeEngine.parquet.enabled` | Mặc định `true`. Đặt `false` để Spark đọc file Parquet, Rust chỉ tính tiếp trên các dòng đọc được |
| `spark.sql.nativeEngine.parquet.write.enabled` | Mặc định `true`. Đặt `false` để Spark ghi file Parquet |
| `spark.sql.nativeEngine.text.enabled` | Mặc định `true`. Đặt `false` để Spark đọc file TEXT, JSON, CSV |
| `spark.sql.nativeEngine.text.write.enabled` | Mặc định `true`. Đặt `false` để Spark ghi file TEXT, JSON, CSV |
| `spark.sql.nativeEngine.avro.enabled` | Mặc định `true`. Đặt `false` để Spark đọc file Avro |
| `spark.sql.nativeEngine.avro.write.enabled` | Mặc định `true`. Đặt `false` để Spark ghi file Avro |
| `spark.sql.nativeEngine.orc.enabled` | Mặc định `true`. Đặt `false` để Spark đọc file ORC |
| `spark.sql.nativeEngine.orc.write.enabled` | Mặc định `true`. Đặt `false` để Spark ghi file ORC |
| `spark.sql.nativeEngine.hostExpressions.enabled` | Mặc định `true`. Đặt `false` để toán tử có hàm hoặc hàm gộp chưa có bản Rust chạy hẳn bằng Spark |
| `spark.sql.nativeEngine.shuffle.enabled` | Mặc định `true`. Đặt `false` để chia lại dữ liệu theo từng dòng như Spark |

JVM của driver và executor cần thêm tham số `--enable-native-access=ALL-UNNAMED`. Thư mục `jars` của Spark cần file jar của module JVM và `protobuf-java` 4.33.5, vì bản phân phối Spark không kèm thư viện này.

Dùng `explain` để biết phần nào chạy bằng Rust: các toán tử đó có tên bắt đầu bằng `Native`, ví dụ `NativeProjectFilter`.

## Đóng gói Docker

[Dockerfile](../Dockerfile) thêm engine vào một image Spark đã có. Tạo image Spark trước bằng `bin/docker-image-tool.sh` ở bản phân phối Spark, image đó dùng sẵn Java 25. Sau đó chạy trong `sql/native`:

```bash
docker build --build-arg SPARK_IMAGE=<registry>/spark:<tag> -t <registry>/spark-native:<tag> .
```

Image mới bật sẵn engine bằng `docker/spark-defaults.conf`. Trên Kubernetes, cấu hình lấy từ máy chạy `spark-submit`, nên các dòng trong file đó phải có ở máy này.
