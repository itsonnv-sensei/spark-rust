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

# Engine Rust hỗ trợ những gì

Tài liệu này là hợp đồng giữa phần JVM và phần Rust. Bảng nào nói "Rust" thì kết quả phải giống hệt Spark. Mọi thứ không có trong bảng đều do Spark chạy như cũ.

Cột "Đợt" cho biết khi nào phần đó có mặt. Trước đợt đó, phần JVM phải trả về Spark.

## 1. Kiểu dữ liệu

| Kiểu Spark | Arrow bên trong Rust | Arrow qua giao diện C | Đợt |
|---|---|---|---|
| BOOLEAN | Boolean | bool | 2 |
| TINYINT, SMALLINT, INT, BIGINT | Int8, Int16, Int32, Int64 | int8 đến int64 | 2 |
| FLOAT, DOUBLE | Float32, Float64 | float32, float64 | 2 |
| STRING, collation nhị phân | **Binary** | utf8 | 2 |
| BINARY | Binary | binary | 2 |
| DATE | Date32 | date32 | 2 |
| TIMESTAMP | Timestamp(µs, múi giờ phiên) | timestamp[us, múi giờ] | 2 |
| TIMESTAMP_NTZ | Timestamp(µs) | timestamp[us] | 2 |
| DECIMAL(p, s), s ≥ 0 | Decimal128(p, s) | decimal128 | 2 để đi qua, 4 để tính |
| STRING có collation khác | – | – | Spark |
| ARRAY, MAP, STRUCT, VARIANT, INTERVAL, TIME, CHAR, VARCHAR, UDT | – | – | Spark |

**Vì sao STRING là Binary trong Rust:** Spark cho phép chuỗi chứa byte không hợp lệ UTF-8, còn `StringArray` của Rust coi đó là lỗi không xác định. Hai kiểu có cùng cách bố trí bộ nhớ, nên chỉ đổi nhãn kiểu lúc vào và lúc ra, không chép dữ liệu. Không được tạo `str` từ dữ liệu của người dùng.

## 2. Toán tử

| Toán tử Spark | Điều kiện để chạy bằng Rust | Đợt |
|---|---|---|
| `ProjectExec`, `FilterExec` chỉ gồm cột, `as` và hằng số | Mọi cột vào và ra có kiểu ở mục 1 | 2 |
| `ProjectExec`, `FilterExec` có biểu thức | Mọi biểu thức có trong mục 3 và 4 | 3 |
| Đọc Parquet, `HashAggregateExec` | Bổ sung khi vào đợt 4 | 4 |
| Toán tử khác | – | Spark |

- Chỉ thay toán tử khi mọi cột vào và ra đều có kiểu được hỗ trợ.
- Các toán tử được hỗ trợ nằm liền nhau gộp thành một `NativeExec`.
- Đầu vào là dòng của bất kỳ toán tử Spark nào, được đổi sang Arrow theo từng batch. Mỗi batch dừng ở `spark.sql.execution.arrow.maxRecordsPerBatch` dòng hoặc `spark.sql.execution.arrow.maxBytesPerBatch` byte.
- Truy vấn streaming luôn do Spark chạy.
- Biểu thức lồng quá sâu, khoảng 27 phép tính lồng nhau, do Spark chạy. Chuỗi `AND` và `OR` không bị giới hạn này.
- Một biểu thức không hỗ trợ thì cả toán tử chứa nó trả về Spark, không tách đôi.
- Biểu thức không tất định (`rand`, `uuid`, ...), subquery và UDF trả về Spark.

## 3. Biểu thức

Tất cả thuộc đợt 3, trừ các dòng ghi khác.

| Biểu thức | Kiểu | LEGACY | ANSI | TRY |
|---|---|---|---|---|
| `+ - *` | Số nguyên | Quay vòng | Báo lỗi khi tràn | null khi tràn |
| `+ - *` | Số thực | Theo IEEE 754 | Như LEGACY | Như LEGACY |
| `/` | FLOAT, DOUBLE | null khi chia cho 0 | Báo lỗi khi chia cho 0 | Như LEGACY |
| `div` | BIGINT | null khi chia cho 0; nhỏ nhất chia −1 thì quay vòng | Báo lỗi cả hai trường hợp | Spark |
| `%` | Số nguyên, số thực | null khi chia cho 0 | Báo lỗi khi chia cho 0 | Như LEGACY |
| `pmod` | Số nguyên, số thực | null khi chia cho 0 | Báo lỗi khi chia cho 0 | Spark |
| Đổi dấu, `abs` | Số nguyên | Quay vòng | Báo lỗi ở giá trị nhỏ nhất | Spark |
| Đổi dấu, `abs` | Số thực | Không lỗi | Không lỗi | Spark |
| `= <=> < <= > >=` | Mọi kiểu ở mục 1 trừ DECIMAL | Không lỗi | Không lỗi | – |
| `AND OR NOT`, `IS NULL`, `IS NOT NULL` | BOOLEAN; mọi kiểu với hai phép cuối | Không lỗi | Không lỗi | – |
| `IN` | Danh sách chỉ gồm hằng số, kiểu như phép so sánh | Không lỗi | Không lỗi | – |
| `COALESCE`, `IF`, `CASE` | Mọi kiểu ở mục 1 | Theo biểu thức con | Theo biểu thức con | – |
| Tất cả phép trên với DECIMAL | DECIMAL | Đợt 4 | Đợt 4 | Đợt 4 |

Trước đợt 4, phép trên DECIMAL trả về Spark với mã `EXPRESSION`. `try_abs`, `try_negative` trên số nguyên có mã `EVAL_MODE`.

- Số 0 âm cũng là số 0 khi kiểm tra chia cho 0.
- `x % -1` với x nhỏ nhất cho kết quả 0, không phải lỗi. Rust phải dùng `wrapping_rem`.
- `pmod` theo đúng công thức của `MathUtils.pmod`, kể cả khi số chia âm.
- `IN` với hơn 10 hằng số được Spark đổi thành `InSet`. Khi giá trị là NaN và danh sách có null nhưng không có NaN, engine trả về null như mã Spark sinh ra. Spark chạy thông dịch trả về false.
- `IN` với danh sách rỗng trả về Spark, vì kết quả còn phụ thuộc `spark.sql.legacy.nullInEmptyListBehavior`.

## 4. CAST

Tất cả thuộc đợt 3. Kiểu nguồn ở cột trái.

| Từ | Sang số nguyên | Sang số thực | Sang BOOLEAN | Sang STRING |
|---|---|---|---|---|
| BOOLEAN | Rust | Rust | Rust | Rust |
| Số nguyên | Rust | Rust | Rust | Rust |
| Số thực | Rust | Rust | Rust | Spark |
| DATE | Spark | Spark | Spark | Rust |
| Kiểu khác | Spark | Spark | Spark | Spark |

CAST sang cùng kiểu không được gửi sang Rust.

DATE sang STRING trả về Spark khi `spark.sql.legacy.timeParserPolicy` là `LEGACY`, vì chế độ đó dùng lịch cũ.

| Trường hợp | LEGACY | ANSI | TRY |
|---|---|---|---|
| Số nguyên sang số nguyên hẹp hơn | Cắt bớt bit cao | Báo lỗi khi tràn | null khi tràn |
| Số thực sang INT, BIGINT | Bão hoà ở hai đầu; NaN thành 0 | Báo lỗi khi tràn hoặc NaN | null |
| Số thực sang TINYINT, SMALLINT | Bão hoà về INT rồi cắt bớt bit | Báo lỗi khi tràn hoặc NaN | null |

Chế độ ANSI kiểm tra biên bằng `floor(v) <= max` và `ceil(v) >= min`, nên `127.9` sang TINYINT hợp lệ và cho 127.

## 5. Thứ tự tính

Rust tính theo cột, Spark tính từng dòng và bỏ qua phần không cần. Nếu Rust tính thừa, nó có thể báo lỗi ở dòng mà Spark không báo.

| Biểu thức | Tính trước | Chỉ tính phần sau ở dòng mà |
|---|---|---|
| `+ - *`, so sánh trừ `<=>` | Vế trái | Vế trái khác null |
| `/ div % pmod`, LEGACY và TRY | **Vế phải** | Vế phải khác null và khác 0 |
| `/ div % pmod`, ANSI | **Vế phải** | Vế phải khác null |
| `<=>` | Vế trái | Mọi dòng |
| `AND` | Vế trái | Vế trái là true hoặc null |
| `OR` | Vế trái | Vế trái là false hoặc null |
| `COALESCE` | Từ trái sang | Các vế trước đều null |
| `IF`, `CASE` | Điều kiện | Điều kiện là true thì tính giá trị; ngược lại tính nhánh kế |

Điều kiện của `FilterExec` gồm nhiều phần nối bằng `AND`. Spark có thể đổi chỗ các phần `IS NOT NULL`, nên JVM viết lại điều kiện theo thứ tự của `GeneratePredicateHelper.filterEvaluation` trước khi gửi. Rust chỉ việc tính `AND` từ trái sang.

Chỉ cần lọc dòng khi phần tính sau có thể báo lỗi (`can_raise`). Phần không thể báo lỗi được tính trên cả batch để nhanh hơn.

## 6. Báo lỗi

Rust không tự viết thông điệp lỗi. Khi một dòng có lỗi:

1. Rust trả về mã biểu thức và giá trị của các biểu thức con ở dòng đó.
2. JVM lấy biểu thức gốc của Spark, thay con bằng các giá trị ấy, rồi gọi `eval`.
3. Spark ném ra đúng lỗi của nó, gồm điều kiện lỗi, thông điệp và vị trí trong câu truy vấn.
4. Nếu `eval` không ném lỗi, hai bên đang hiểu khác nhau: JVM báo `INTERNAL_ERROR` kèm mã biểu thức.

**Dòng lỗi phải là dòng đầu tiên theo thứ tự đọc.** Khi một batch có lỗi ở dòng k, toán tử tính lại các dòng trước k, trả chúng ra, rồi mới báo lỗi ở lần đọc kế tiếp. Lỗi của toán tử Spark nằm dưới đoạn Rust cũng theo quy tắc này. Nhờ vậy `LIMIT` dừng trước dòng lỗi thì câu truy vấn vẫn thành công như Spark.

## 7. Số thực

- So sánh: NaN bằng NaN; NaN lớn hơn mọi số; −0.0 bằng 0.0. Hàm so sánh có sẵn của Arrow **không** làm như vậy.
- Kết quả giữ nguyên dấu của số 0, theo đúng phép tính của Java.
- Test so từng bit, riêng các NaN được coi là như nhau.

## 8. Lý do trả về Spark

Test so đúng các mã này. Mỗi lý do được gắn vào toán tử và ghi vào log, kèm tên phần không được hỗ trợ. Khi engine bị tắt bằng cấu hình thì không ghi gì.

| Mã | Nghĩa |
|---|---|
| `JAVA_VERSION` | Java dưới 22 |
| `LIBRARY_NOT_FOUND` | Không nạp được thư viện native |
| `OPERATOR` | Toán tử chưa hỗ trợ |
| `DATA_TYPE` | Có cột mang kiểu chưa hỗ trợ |
| `COLLATION` | Chuỗi có collation khác nhị phân |
| `EXPRESSION` | Biểu thức chưa hỗ trợ |
| `EVAL_MODE` | Biểu thức có hỗ trợ nhưng không ở chế độ này |
| `CAST` | Cặp kiểu của CAST chưa hỗ trợ |
| `NON_DETERMINISTIC` | Biểu thức không tất định |

## 9. Khác biệt đã biết

- Dữ liệu đi qua engine được gom theo batch, nên số dòng đã đọc từ nguồn có thể nhiều hơn Spark khi có `LIMIT`. Kết quả không đổi.
- Ở chế độ ANSI, engine có thể báo lỗi mà Spark không báo. Khi sinh mã, Spark chỉ tính một cột của `Project` lúc toán tử phía trên cần tới nó, ví dụ sau khi join đã loại dòng. Engine luôn tính đủ mọi cột, giống Spark khi tắt `spark.sql.codegen.wholeStage`.
- Khi một dòng có nhiều lỗi, câu truy vấn hỏng ở cả hai bên nhưng lỗi được báo có thể khác:
  - Spark báo lỗi của biểu thức con dùng chung trước, engine báo theo thứ tự cột.
  - Với phép chia ở chế độ ANSI mà hai vế đều không thể null, Spark báo chia cho 0 trước khi tính vế trái. Engine tính vế trái trước, giống Spark khi tắt sinh mã.
- Khi có luật dạng cột, Spark không còn ghi thẳng dạng cột vào nguồn native. Xem `ApplyColumnarRulesAndInsertTransitions`.
