# spark-rust

Dự án thử nghiệm đưa phần tính toán của Spark sang Rust, bắt đầu từ mã nguồn Apache Spark.

> Đây là bản phái sinh, không phải bản phát hành chính thức và không liên kết với Apache Software Foundation.
> Bản chính thức nằm ở <https://spark.apache.org/>.

## Nguồn gốc

| Mục | Giá trị |
|---|---|
| Mã nguồn gốc | Apache Spark, nhánh `master` |
| Commit gốc | `513c077e9959` |
| Ngày lấy | 24/12/2026 |
| Phiên bản | 5.0.0-SNAPSHOT, bản đang phát triển |
| Giấy phép | Apache License 2.0 |

## Khác gì so với bản gốc

- Bỏ cấu hình GitHub, CI, website và Binder của Apache.
- Bỏ script phát hành, gộp PR và quản lý JIRA trong `dev/`.
- Bỏ tài liệu quy trình đóng góp nội bộ và công cụ kiểm tra đi kèm.
- Bỏ 7 file mã nguồn không còn nơi nào sử dụng.
- Sửa `dev/sparktestsupport` và test của nó theo các phần đã bỏ.

Chưa thay đổi hành vi của engine. Bộ test SQL được giữ nguyên để đối chiếu khi chuyển sang Rust.

## Cấu trúc chính

| Thư mục | Nội dung |
|---|---|
| `core` | Lập lịch, shuffle, quản lý bộ nhớ |
| `sql/catalyst`, `sql/core` | Phân tích, tối ưu và thực thi SQL |
| `sql/native/engine`, `sql/native/jvm` | Engine Rust cho Spark SQL, xem [hướng dẫn](sql/native/engine/README.md) |
| `sql/native/rust` | Bộ SDK Rust để viết nguồn dữ liệu |
| `sql/hive`, `sql/hive-thriftserver` | Kết nối Hive và Thrift Server |
| `sql/connect` | Spark Connect |
| `python` | PySpark |
| `connector` | Kafka, Avro, Protobuf và các connector khác |
| `resource-managers` | Kubernetes và YARN |

## Build

Cần Java 21.

```bash
./build/mvn -DskipTests clean package
```

## Chạy thử

```bash
./bin/spark-shell
./bin/pyspark
```

Trong `spark-shell`, lệnh sau phải trả về 1.000.000.000:

```scala
spark.range(1000 * 1000 * 1000).count()
```

## Đóng gói Docker

Build xong thì tạo image bằng script có sẵn, cần chạy ở thư mục gốc:

```bash
./bin/docker-image-tool.sh -r <registry> -t <tag> build
```

## Chạy test

```bash
./dev/run-tests
```

Kiểm tra nhanh phần công cụ build, không cần build Spark:

```bash
python3 -m unittest discover -s dev/sparktestsupport/tests -t dev
```

## Giấy phép

Phát hành theo Apache License 2.0, xem [LICENSE](LICENSE) và [NOTICE](NOTICE).
Apache Spark, Spark và Apache là nhãn hiệu của Apache Software Foundation.
