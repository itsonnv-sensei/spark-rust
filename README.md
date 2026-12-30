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
- Thêm engine Rust chạy phần tính toán của Spark SQL, xem [phạm vi hỗ trợ](sql/native/jvm/HO_TRO.md):
  - Đọc và ghi Parquet, ORC, Avro, CSV, JSON, TEXT.
  - `Filter`, `Project`, `GROUP BY`, `JOIN`, `ORDER BY`, hàm cửa sổ, chia lại dữ liệu giữa các stage.
  - 479 trong 574 hàm có sẵn chạy trọn bằng Rust. Hàm còn lại và UDF Scala, Java do JVM tính theo lô.

Phân tích, tối ưu, lập lịch câu truy vấn và lớp nối với Rust vẫn là mã Scala, Java của Spark. Engine Rust chỉ hoạt động khi được bật bằng [cấu hình](sql/native/engine/README.md#bật-engine). Không bật thì Spark chạy như bản gốc. Bộ test SQL được giữ nguyên để đối chiếu khi chuyển sang Rust.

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

Muốn image có sẵn engine Rust thì làm tiếp theo [hướng dẫn đóng gói](sql/native/engine/README.md#đóng-gói-docker).

## Chạy test

```bash
./dev/run-tests
```

Test của engine Rust chạy riêng, xem [Build và test](sql/native/engine/README.md#build-và-test).

Kiểm tra nhanh phần công cụ build, không cần build Spark:

```bash
python3 -m unittest discover -s dev/sparktestsupport/tests -t dev
```

## Giấy phép

Phát hành theo Apache License 2.0, xem [LICENSE](LICENSE) và [NOTICE](NOTICE).
Apache Spark, Spark và Apache là nhãn hiệu của Apache Software Foundation.
