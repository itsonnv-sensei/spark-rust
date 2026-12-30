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
| DECIMAL(p, s), 0 ≤ s ≤ p | Decimal128(p, s) | decimal128 | 2 để đi qua, 4 để tính |
| STRING có collation khác nhị phân | Binary | utf8 | 19, chỉ biểu thức ở mục 3.2 |
| ARRAY\<T\>, T có trong bảng này | List, phần tử tên `element` | list | 12 |
| MAP\<K, V\> | Map, `entries` gồm `key` và `value` | map | 12 |
| STRUCT | Struct, trường tên `c0`, `c1`, ... theo vị trí | struct | 12 |
| INTERVAL năm tháng | Int32, số tháng | int32 | 13 |
| INTERVAL ngày giờ | Int64, số micro giây | int64 | 13 |
| TIME | Int64, số nano giây | int64 | 13 |
| INTERVAL lịch (`CalendarInterval`) | Struct: Int32 số tháng, Int32 số ngày, Int64 micro giây | struct | 17 |
| TIMESTAMP_NTZ(p), TIMESTAMP_LTZ(p), p từ 7 đến 9 | Struct: Int64 micro giây, Int16 nano giây lẻ | struct | 17 |
| VARIANT | Struct: Binary giá trị, Binary metadata | struct | 17 |
| VOID | Boolean, toàn NULL | bool | 18 |
| CHAR, VARCHAR, UDT | – | – | Spark |

Kiểu lồng nhau đi được qua mọi toán tử ở mục 2. ARRAY và STRUCT làm được khoá nối, khoá nhóm và khoá sắp xếp, MAP chỉ làm khoá nhóm. Engine tự đọc cột lồng nhau của file Parquet, xem mục 10. Một mảng Arrow chứa tối đa 2 GB, nên khi kết quả của một biểu thức vượt 256 MB thì batch được cắt đôi và tính lại.

Cột CHAR, VARCHAR của bảng thường đã được Spark đổi thành STRING trước khi chạy, nên vẫn chạy bằng Rust. Bước đệm và kiểm tra độ dài khi đọc, ghi cũng vậy, xem mục 11.6.

Cột VOID chỉ có NULL nên đi qua mọi toán tử dưới dạng BOOLEAN toàn NULL. Riêng đọc và ghi file có cột VOID vẫn do Spark làm.

Rust thấy INTERVAL và TIME là số nguyên, nên chỉ các biểu thức ở mục 11.7 được nhận hai kiểu này. Biểu thức khác có chúng trong đối số hoặc kết quả đều để Spark chạy.

Với chuỗi có collation khác nhị phân, Rust chỉ thấy các byte gốc nên không tự so được. Mục 3.2 kê những gì được phép làm trên kiểu này.

INTERVAL lịch, timestamp nano và VARIANT được giữ dưới dạng STRUCT theo đúng thứ tự trường mà `ColumnVector` của Spark đọc. Rust không biết đó là kiểu riêng, nên chỉ biểu thức kê ở `CompositeTypes.permits` được nhận chúng: chuyển nguyên giá trị (cột, hằng, `IF`, `CASE`, `COALESCE`, `IS NULL`), tạo và lấy phần tử của kiểu lồng nhau. Timestamp nano còn làm được khoá nối, khoá nhóm, khoá sắp xếp và đối số của `hash`, `xxhash64`. Hàm riêng của từng kiểu ở mục 11.8, 11.9 và 11.10. Biểu thức khác thì xem mục 3.1.

**Vì sao STRING là Binary trong Rust:** Spark cho phép chuỗi chứa byte không hợp lệ UTF-8, còn `StringArray` của Rust coi đó là lỗi không xác định. Hai kiểu có cùng cách bố trí bộ nhớ, nên chỉ đổi nhãn kiểu lúc vào và lúc ra, không chép dữ liệu. Không được tạo `str` từ dữ liệu của người dùng.

## 2. Toán tử

| Toán tử Spark | Điều kiện để chạy bằng Rust | Đợt |
|---|---|---|
| `ProjectExec`, `FilterExec` chỉ gồm cột, `as` và hằng số | Mọi cột vào và ra có kiểu ở mục 1 | 2 |
| `ProjectExec`, `FilterExec` có biểu thức | Mọi biểu thức có trong mục 3, 4 và 11 | 3 |
| `FileSourceScanExec` đọc Parquet | Mục 10 | 4, 13 |
| `FileSourceScanExec` đọc TEXT, JSON, CSV | Mục 10.5 | 16 |
| `FileSourceScanExec` đọc ORC | Mục 10.6 | 18 |
| `FileSourceScanExec` đọc Avro | Mục 10.7 | 20 |
| `HashAggregateExec`, mọi bước | Mục 12 | 5, 10 |
| `SortAggregateExec` | Mục 12 | 11 |
| `ObjectHashAggregateExec` | Mục 12 | 13 |
| `BroadcastHashJoinExec` | Mục 13 | 6 |
| `BroadcastNestedLoopJoinExec` | Mục 13 | 11 |
| `SortMergeJoinExec`, `ShuffledHashJoinExec` | Mục 13 | 10 |
| `CartesianProductExec` | Mục 13 | 13 |
| `SortMergeAsOfJoinExec` | Mục 13 | 16 |
| `UpdatingSessionsExec`, `MergingSessionsExec` | Mục 16 | 16 |
| `ExpandExec` | Mọi biểu thức chiếu được hỗ trợ, xem mục 14 | 6 |
| `GenerateExec` | Mục 14 | 12 |
| `SortExec`, `LocalLimitExec`, `GlobalLimitExec` | Mục 15 | 10 |
| `TakeOrderedAndProjectExec` | Mục 15 | 22 |
| `WindowExec`, `WindowGroupLimitExec` | Mục 16 | 10 |
| `ShuffleExchangeExec` đứng ngay trên một đoạn Rust | Mục 17 | 10, 11 |
| `CoalesceExec` | Con trả batch Arrow, batch được chuyển thẳng | 14 |
| `RangeExec` | Nằm dưới một đoạn Rust có phép tính, dãy số không vượt BIGINT | 14 |
| `SampleExec` | Không hoàn lại, thứ tự dòng vào như Spark, cột `Project` bên dưới không thể báo lỗi | 14 |
| `InMemoryTableScanExec`, `FileSourceScanExec`, `BatchScanExec` trả batch cột | Vẫn do Spark đọc, batch được chép theo cột sang Arrow, mọi kiểu ở mục 1. Cột CHAR, VARCHAR phải chuẩn hoá lúc đọc thì đi đường dòng | 15 |
| `UnionExec` | Không cần thay: đầu ra dạng cột của các nhánh Rust được chuyển thẳng lên trên | 10 |
| `WriteFilesExec` ghi Parquet | Mục 18 | 14 |
| `WriteFilesExec` ghi TEXT, CSV, JSON | Mục 18.1 | 18 |
| `WriteFilesExec` ghi ORC | Mục 18.2 | 19 |
| `WriteFilesExec` ghi Avro | Mục 18.3 | 20 |
| Toán tử khác | – | Spark |

- Chỉ thay toán tử khi mọi cột vào và ra đều có kiểu được hỗ trợ.
- Các toán tử được hỗ trợ nằm liền nhau gộp thành một `NativeExec`, tối đa 30 toán tử.
- Đầu vào là dòng của bất kỳ toán tử Spark nào, được đổi sang Arrow theo từng batch. Mỗi batch dừng ở `spark.sql.execution.arrow.maxRecordsPerBatch` dòng hoặc `spark.sql.execution.arrow.maxBytesPerBatch` byte. Số dòng bằng 0 hoặc âm được hiểu là 10000.
- Rust dựng mỗi biểu thức thành một mảng đủ mọi dòng của batch, trừ hằng số trong phép so sánh, `CASE` và `COALESCE` thì chỉ giữ một giá trị. Khi các mảng này có thể vượt 64 MB, ví dụ có hằng chuỗi rất dài hoặc `CASE` hàng nghìn nhánh, batch tự giảm số dòng.
- Truy vấn streaming chỉ chạy phần không giữ trạng thái bằng Rust, xem mục 19.
- Biểu thức lồng quá sâu, khoảng 27 phép tính lồng nhau, do Spark chạy. Chuỗi `AND` và `OR` không bị giới hạn này.
- Biểu thức chưa có bản Rust được gửi về cho JVM tính theo lô, xem mục 3.1. Khi tắt cách này hoặc biểu thức không đủ điều kiện, cả toán tử chứa nó trả về Spark.
- Hàm phụ thuộc vị trí dòng (`rand`, `uuid`, `monotonically_increasing_id`, ...) chỉ chạy bằng Rust trong `ProjectExec`, xem mục 11.5. Biểu thức không tất định khác trả về Spark.
- Subquery trả một giá trị do Spark chạy trước, rồi engine nhận kết quả như một hằng số. `IN (subquery)` không đổi được thành phép nối thì trả về Spark.
- Toán tử phải thấy trọn partition (mọi bước gộp, sắp xếp, window, hàm theo vị trí) được tách khỏi phần đọc Parquet bên dưới, vì engine đọc riêng từng file. Phần dưới có thể chỉ còn việc đọc file.
- Toán tử nằm dưới `input_file_name()`, `input_file_block_start()` hoặc `input_file_block_length()` trong cùng stage do Spark chạy. Các hàm này lấy tên file của dòng đang đọc, còn engine đọc trước cả batch.

## 3. Biểu thức

Tất cả thuộc đợt 3, trừ các dòng ghi khác.

| Biểu thức | Kiểu | LEGACY | ANSI | TRY |
|---|---|---|---|---|
| `+ - *` | Số nguyên | Quay vòng | Báo lỗi khi tràn | null khi tràn |
| `+ - *` | Số thực | Theo IEEE 754 | Như LEGACY | Như LEGACY |
| `/` | FLOAT, DOUBLE | null khi chia cho 0 | Báo lỗi khi chia cho 0 | Như LEGACY |
| `div` | BIGINT | null khi chia cho 0; nhỏ nhất chia −1 thì quay vòng | Báo lỗi cả hai trường hợp | Spark |
| `div` | Hai INTERVAL cùng loại | null khi chia cho 0 | Báo lỗi khi chia cho 0 | Spark |
| `%` | Số nguyên, số thực | null khi chia cho 0 | Báo lỗi khi chia cho 0 | Như LEGACY |
| `pmod` | Số nguyên, số thực | null khi chia cho 0 | Báo lỗi khi chia cho 0 | Spark |
| Đổi dấu, `abs` | Số nguyên | Quay vòng | Báo lỗi ở giá trị nhỏ nhất | null ở giá trị nhỏ nhất |
| Đổi dấu, `abs` | Số thực | Không lỗi | Không lỗi | Như LEGACY |
| `+` một ngôi | Mọi kiểu số ở mục 1 | Bỏ qua, chỉ gửi biểu thức con | Như LEGACY | – |
| `= <=> < <= > >=` | Mọi kiểu ở mục 1, trừ kiểu chứa MAP | Không lỗi | Không lỗi | – |
| `AND OR NOT`, `IS NULL`, `IS NOT NULL` | BOOLEAN; mọi kiểu với hai phép cuối | Không lỗi | Không lỗi | – |
| `IN` | Kiểu như phép so sánh; danh sách có phần tử không phải hằng thì tối đa 100 phần tử, vế trái là phép tính thì tối đa 10 | Theo biểu thức con | Theo biểu thức con | – |
| `COALESCE`, `IF`, `CASE` | Mọi kiểu ở mục 1 | Theo biểu thức con | Theo biểu thức con | – |
| `+ - * / %` | DECIMAL | null khi tràn hoặc chia cho 0 | Báo lỗi cả hai trường hợp | Như LEGACY |
| `pmod`, `div` | DECIMAL | null khi tràn hoặc chia cho 0 | Báo lỗi cả hai trường hợp | Spark |
| Đổi dấu, `abs` | DECIMAL | Không lỗi | Không lỗi | Như LEGACY |

So sánh hai DECIMAL mà kiểu chung cần hơn 38 chữ số thì Spark dùng biểu thức riêng, nên trả về Spark với mã `EXPRESSION`.

- DECIMAL có từ đợt 4. Hai vế của phép tính được khác precision và scale, kiểu kết quả do Spark quyết định. Kết quả làm tròn HALF_UP về scale đó.
- `div` trên DECIMAL trả về BIGINT. Thương vượt BIGINT thì LEGACY cắt bớt bit cao như Spark.

- Số 0 âm cũng là số 0 khi kiểm tra chia cho 0.
- `x % -1` với x nhỏ nhất cho kết quả 0, không phải lỗi. Rust phải dùng `wrapping_rem`.
- `pmod` theo đúng công thức của `MathUtils.pmod`, kể cả khi số chia âm.
- `IN` với hơn 10 hằng số được Spark đổi thành `InSet`. Khi giá trị là NaN và danh sách có null nhưng không có NaN, engine trả về null như mã Spark sinh ra. Spark chạy thông dịch trả về false.
- `IN` với danh sách rỗng trả về Spark, vì kết quả còn phụ thuộc `spark.sql.legacy.nullInEmptyListBehavior`.

### 3.1. Biểu thức do JVM tính

Biểu thức không có trong tài liệu này, gồm cả UDF viết bằng Scala và Java, vẫn nằm được trong một toán tử Rust. Mỗi batch, Rust gửi các cột mà biểu thức đó đọc sang JVM, JVM tính từng dòng bằng mã của Spark rồi trả về một cột. Các biểu thức còn lại của toán tử vẫn chạy bằng Rust.

JVM sinh một vòng lặp đọc thẳng cột và ghi thẳng kết quả (`HostLoopCompiler`). Kết quả là ARRAY, MAP, STRUCT, biểu thức không sinh được mã, hoặc mã dài quá 8000 byte thì JVM tính qua từng đối tượng dòng, chậm hơn nhưng cùng kết quả.

- Điều kiện: biểu thức tất định, có ít nhất một biểu thức con, không chứa subquery ngoài loại trả một giá trị, mọi cột vào và kiểu trả về có ở mục 1.
- Cả nhánh từ biểu thức chưa có bản Rust trở xuống do JVM tính, kể cả những hàm con mà Rust có.
- JVM chỉ nhận những dòng mà Spark cũng tính, theo mục 5. Dòng lỗi đầu tiên được báo đúng như mục 6, lỗi là ngoại lệ gốc của Spark hoặc của UDF.
- Hàm có bản Rust nhưng gặp giá trị mà Rust không chắc cho cùng kết quả thì cả batch được tính lại theo cách này.
- Tắt bằng `spark.sql.nativeEngine.hostExpressions.enabled=false`. Khi đó cả toán tử trả về Spark với mã lý do ở mục 8.
- UDF viết bằng Python không thuộc loại này, chúng là toán tử riêng do Spark chạy.

### 3.2. Chuỗi có collation khác nhị phân

Áp dụng cho `UTF8_LCASE`, `UTF8_BINARY_RTRIM`, `UTF8_LCASE_RTRIM` và các collation theo ngôn ngữ của ICU như `UNICODE_CI`, `vi`.

| Việc | LCASE và RTRIM | ICU |
|---|---|---|
| Đi qua cột, hằng, `IF`, `CASE`, `COALESCE`, `IS NULL`, tạo và lấy phần tử của kiểu lồng nhau | Rust | Rust |
| `= <=> < <= > >=`, `IN` với danh sách hằng | Rust, so theo khoá collation | JVM tính |
| `contains`, `startswith`, `endswith`, `instr`, `replace`, `substring_index`, `lower`, `upper` | Rust | JVM tính |
| `trim`, `ltrim`, `rtrim`, `btrim`, `locate`, `position`, `translate`, `find_in_set`, `split_part` với số thứ tự hằng, `greatest`, `least`, `nullif` | Rust | JVM tính |
| `concat`, `concat_ws`, `substring`, `left`, `right`, `length`, `reverse`, `lpad`, `rpad`, `repeat`, `hash`, `xxhash64`, `initcap` (riêng RTRIM không có LCASE) | Rust, chạy trên byte gốc | JVM tính |
| `array_contains`, `array_position`, `array_remove`, `array_distinct`, `array_union`, `array_intersect`, `array_except`, `arrays_overlap`, `sort_array`, `array_min`, `array_max` | Rust, so theo khoá collation | JVM tính |
| CAST qua lại với BOOLEAN, số, DATE, TIMESTAMP, TIMESTAMP_NTZ | Rust | JVM tính |
| Hàm khác, ví dụ `like`, `rlike`, `split` | JVM tính | JVM tính |
| `count`, `first`, `last`, `collect_list` không có `ORDER BY` | Rust | Rust |
| `min`, `max`, `min_by`, `max_by`, `collect_set` trong `GROUP BY` | Rust, so theo khoá collation | Spark |
| `min`, `max`, `min_by`, `max_by` trong window | Rust khi khung bắt đầu từ đầu nhóm, khung trượt thì Spark | Spark |
| Hàm gộp khác phải so chuỗi, ví dụ `mode`, `approx_count_distinct` | Spark | Spark |
| `ORDER BY`, `SORT BY`, khoá của window, chia partition, khi chuỗi là cả khoá chứ không nằm trong kiểu lồng nhau | Rust, so và băm theo khoá collation | Spark |
| `GROUP BY`, `DISTINCT` bằng `HashAggregate`, `SortAggregate` | Rust, trả chuỗi của dòng đầu nhóm | Spark |
| `GROUP BY` bằng `ObjectHashAggregate`, ví dụ có `collect_list` | Spark | Spark |
| `JOIN` theo dấu bằng | Rust, trên khoá collation do Spark thêm vào | Spark với broadcast join, còn lại thì JVM tính khoá, Rust nối |
| Đọc và ghi file Parquet, ORC, CSV, JSON | Rust, cột partition thì Spark | Rust, cột partition thì Spark |
| Đọc Avro | Spark | Spark |

- LCASE đổi từng ký tự sang chữ thường theo Unicode 17 như ICU mà Spark dùng. Chuỗi tiếng Việt chạy hoàn toàn bằng Rust.
- Các hàm tìm trong chuỗi nhờ JVM tính cả batch khi chuỗi được tìm có chữ `İ` hoặc sai UTF-8.
- Engine gộp vài cặp hàm làm một, như `split(...)[i]`, `regexp_count`. Trên các chuỗi này cả cặp do JVM tính, vì Spark tách chuỗi theo collation.
- Bật `spark.sql.legacy.collationAwareHashFunctions` thì `hash`, `xxhash64` trên các chuỗi này do JVM tính.
- Phần do Spark làm có mã lý do `COLLATION`. Phần "JVM tính" cũng về Spark khi tắt `spark.sql.nativeEngine.hostExpressions.enabled`.

## 4. CAST

Thuộc đợt 3, riêng DECIMAL thuộc đợt 4, STRING và TIMESTAMP thuộc đợt 5. Kiểu nguồn ở cột trái.

| Từ | Số nguyên | Số thực | DECIMAL | BOOLEAN | STRING | DATE | TIMESTAMP | TIMESTAMP_NTZ |
|---|---|---|---|---|---|---|---|---|
| BOOLEAN | Rust | Rust | Rust | Rust | Rust | – | Rust | – |
| Số nguyên | Rust | Rust | Rust | Rust | Rust | – | Rust | – |
| Số thực | Rust | Rust | Rust | Rust | Spark | – | Rust | – |
| DECIMAL | Rust | Rust | Rust | Rust | Rust | – | Rust | – |
| STRING | Rust | Rust | Rust | Rust | Rust | Rust | Rust | Rust |
| DATE | Spark | Spark | Spark | Spark | Rust | Rust | Rust | Rust |
| TIMESTAMP | Rust | Rust | Rust | Spark | Rust | Rust | Rust | Rust |
| TIMESTAMP_NTZ | – | – | – | – | Rust | Rust | Rust | Rust |

Dấu "–" là cặp kiểu mà Spark không cho đổi. STRING và BINARY đổi qua lại chạy bằng Rust ở cả ba chế độ.

CAST sang cùng kiểu không được gửi sang Rust. Giữa STRING và BINARY cũng không có nút CAST, vì hai kiểu đều là Arrow Binary và Spark giữ nguyên các byte.

DATE sang STRING trả về Spark khi `spark.sql.legacy.timeParserPolicy` là `LEGACY`, vì chế độ đó dùng lịch cũ.

CAST giữa hai ARRAY, hai MAP hoặc hai STRUCT chạy bằng Rust khi CAST của từng phần tử có trong bảng trên. CAST kiểu lồng nhau sang STRING cũng vậy, trừ khi có phần tử FLOAT, DOUBLE, INTERVAL hoặc TIME. Để Spark: `try_cast` kiểu lồng nhau, MAP có khoá có thể trùng sau khi đổi, và ARRAY, MAP, STRUCT nằm bên trong đổi sang STRING.

CAST của INTERVAL và TIME ở mục 11.7, của VARIANT, INTERVAL lịch và timestamp nano ở mục 11.8 đến 11.10.

| Trường hợp | LEGACY | ANSI | TRY |
|---|---|---|---|
| Số nguyên sang số nguyên hẹp hơn | Cắt bớt bit cao | Báo lỗi khi tràn | null khi tràn |
| Số thực sang INT, BIGINT | Bão hoà ở hai đầu; NaN thành 0 | Báo lỗi khi tràn hoặc NaN | null |
| Số thực sang TINYINT, SMALLINT | Bão hoà về INT rồi cắt bớt bit | Báo lỗi khi tràn hoặc NaN | null |
| Bất kỳ sang DECIMAL | null khi không đủ chữ số | Báo lỗi khi không đủ chữ số | null |
| NaN, vô cực sang DECIMAL | null | null | null |
| DECIMAL sang số nguyên | Bỏ phần lẻ rồi cắt bớt bit | Báo lỗi khi tràn | null khi tràn |
| DECIMAL sang STRING | Có thể dùng số mũ, ví dụ `0E-10` | Luôn viết đủ chữ số | Như ANSI |
| Chuỗi không đọc được | null | Báo lỗi | null |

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

Thứ tự đó chỉ đúng khi Spark sinh mã cho bộ lọc. Bảng có hơn 100 cột (`spark.sql.codegen.maxFields`) thì Spark không sinh mã và tính đúng thứ tự viết, nên JVM hỏi `WholeStageCodegenExec.compiles` trước khi sắp lại.

Chỉ cần lọc dòng khi phần tính sau có thể báo lỗi (`can_raise`). Phần không thể báo lỗi được tính trên cả batch để nhanh hơn.

## 6. Báo lỗi

Rust không tự viết thông điệp lỗi. Khi một dòng có lỗi:

1. Rust trả về mã biểu thức và giá trị của các biểu thức con ở dòng đó.
2. JVM lấy biểu thức gốc của Spark, thay con bằng các giá trị ấy, rồi gọi `eval`.
3. Spark ném ra đúng lỗi của nó, gồm điều kiện lỗi, thông điệp và vị trí trong câu truy vấn.
4. Nếu `eval` không ném lỗi, hai bên đang hiểu khác nhau: JVM báo `INTERNAL_ERROR` kèm mã biểu thức.

**Dòng lỗi phải là dòng đầu tiên theo thứ tự đọc.** Khi một batch có lỗi ở dòng k, toán tử tính lại các dòng trước k, trả chúng ra, rồi mới báo lỗi ở lần đọc kế tiếp. Lỗi của toán tử Spark nằm dưới đoạn Rust cũng theo quy tắc này. Nhờ vậy `LIMIT` dừng trước dòng lỗi thì câu truy vấn vẫn thành công như Spark.

Spark xin batch kế tiếp trước khi xét `LIMIT`. Vì thế khi gặp lỗi, JVM trả một batch rỗng trước, lần đọc sau nữa mới ném lỗi.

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
| `COLLATION` | Chuỗi có collation khác nhị phân ở chỗ mà mục 3.2 không nhận |
| `EXPRESSION` | Biểu thức chưa hỗ trợ |
| `EVAL_MODE` | Biểu thức có hỗ trợ nhưng không ở chế độ này |
| `CAST` | Cặp kiểu của CAST chưa hỗ trợ |
| `FILE_SCAN` | Bảng Parquet, ORC, AVRO, TEXT, JSON hoặc CSV có đặc điểm ở mục 10 mà engine chưa đọc được |
| `NON_DETERMINISTIC` | Biểu thức không tất định mà engine chưa có, hoặc toán tử nằm dưới `input_file_name()` |

## 9. Khác biệt đã biết

- Dữ liệu đi qua engine được gom theo batch, nên số dòng đã đọc từ nguồn có thể nhiều hơn Spark khi có `LIMIT`. Kết quả không đổi.
- Ở chế độ ANSI, engine có thể báo lỗi mà Spark không báo. Khi sinh mã, Spark chỉ tính một cột của `Project` lúc toán tử phía trên cần tới nó, ví dụ sau khi join đã loại dòng. Engine luôn tính đủ mọi cột, giống Spark khi tắt `spark.sql.codegen.wholeStage`.
- Ngược lại, có khi Spark báo lỗi mà engine thì không:
  - Spark tính trước biểu thức con dùng chung. Với `select b + (10 div a), c + (10 div a)` mà `a` là 0 còn `b`, `c` là null, Spark báo chia cho 0, engine trả null.
  - Dưới `LIMIT`, Spark vẫn tính bộ lọc cho các dòng còn lại của khối đang đọc, ví dụ khối 1000 dòng của `range`. Engine dừng trước dòng lỗi.
- Khi mã Spark sinh ra quá lớn hoặc không biên dịch được, Spark tính điều kiện lọc theo thứ tự viết. Lúc lập kế hoạch không biết trước điều này nên engine vẫn theo thứ tự của bản sinh mã.
- Đổi `spark.sql.legacy.timeParserPolicy` sang `LEGACY` sau khi câu truy vấn đã lập kế hoạch thì engine không biết. DATE trước 15/10/1582 đổi sang STRING có thể khác Spark.
- Khi một dòng có nhiều lỗi, câu truy vấn hỏng ở cả hai bên nhưng lỗi được báo có thể khác:
  - Spark báo lỗi của biểu thức con dùng chung trước, engine báo theo thứ tự cột.
  - Với phép chia ở chế độ ANSI mà hai vế đều không thể null, Spark báo chia cho 0 trước khi tính vế trái. Engine tính vế trái trước, giống Spark khi tắt sinh mã.
- Khi thiếu bộ nhớ, bước gộp một phần của engine xả các nhóm đang có ra sớm nên trả nhiều dòng hơn Spark. Bước gộp cuối cộng lại nên kết quả đúng, nhưng tổng số thực có thể lệch bit cuối vì thứ tự cộng khác.
- `GROUP BY` theo MAP có giá trị kiểu số là null: mã mà Spark sinh ra cho bước xếp khoá đọc null thành 0, nên hai nhóm bị gộp làm một. Engine làm y như vậy, còn Spark chạy bằng bản thông dịch thì giữ null.
- ORC: bộ lọc `= 0.0` trên cột số thực có -0.0 mà min, max của stripe không cho thấy thì Spark có thể bỏ sót dòng -0.0, engine vẫn trả dòng đó.
- Khi tắt cấu hình nội bộ `spark.sql.execution.combineAdjacentAggregation`, bước Partial và Final có thể nằm trong cùng một đoạn sinh mã. Khi đó Spark chuyển thẳng tổng DECIMAL vượt 38 chữ số sang bước Final, còn engine đã đổi nó thành null, nên `avg` có thể khác Spark.
- Bảng băm của phép nối do engine giữ thêm một bản ngoài bản của Spark, xem mục 13.
- `sum` ở chế độ ANSI báo tràn theo tổng trung gian. Các dòng được chia nhóm khác nhau nên có khi chỉ một bên báo lỗi.
- Dữ liệu mà sắp xếp, gộp, window, nối và shuffle giữ lại được xin qua bộ quản lý bộ nhớ của Spark, thiếu thì đổ ra file tạm. Phép sắp xếp đang giữ dữ liệu cũng ghi ra đĩa khi toán tử khác của cùng task, Rust hay Spark, thiếu chỗ. Bảng băm của phép nối broadcast và các batch đang xử lý nằm ngoài phần đó, nên trên cụm vẫn cần tăng `spark.executor.memoryOverhead`.
- File tạm của engine không được mã hoá. Khi bật `spark.io.encryption.enabled`, các toán tử có thể đổ đĩa do Spark chạy.
- Thứ tự các nhóm mà `GROUP BY` trả ra khác Spark. SQL không quy định thứ tự này, nhưng `first`, `last`, `collect_list` không kèm `ORDER BY` ở phía trên có thể vì thế mà khác.
- `percentile` trên số thực: khi dữ liệu có cả 0.0 lẫn -0.0, dấu của kết quả bằng 0 có thể khác Spark.
- Phiên bản Java và thư viện native chỉ được kiểm tra ở driver. Executor thiếu thư viện hoặc chạy Java dưới 22 thì task hỏng, không quay về Spark.
- Khi có luật dạng cột, Spark không còn ghi thẳng dạng cột vào nguồn native. Xem `ApplyColumnarRulesAndInsertTransitions`.
- Thứ tự phần tử của `collect_set` giống Spark khi Spark gộp bằng bảng băm. Nếu Spark chuyển sang gộp theo sắp xếp, mặc định khi một task có từ 128 nhóm, thứ tự này có thể khác. Các phần tử thì luôn giống.
- `percentile_approx` là phép tính gần đúng, kết quả phụ thuộc cách gộp các bản tóm tắt. Khi một nhóm có nhiều giá trị hơn `accuracy`, hoặc một task có từ 128 nhóm, engine và Spark có thể trả hai giá trị khác nhau nhưng đều nằm trong sai số cho phép.
- INTERVAL lịch chia cho 0 khi tắt ANSI: engine trả null thật, còn mã Spark sinh ra giữ cờ khác null, nên `isnull(...)` bọc ngoài có thể khác.
- `variant_delete`, `variant_pick` nhiều đường dẫn: khi một dòng có hai lỗi khác nhau thì lỗi được báo có thể khác Spark.
- Hàm gộp do JVM giữ vùng đệm (mục 12.1): Spark chuyển sang gộp theo sắp xếp khi một task có từ 128 nhóm, còn engine thì không, nên thứ tự gộp các vùng đệm khác nhau. Sketch xấp xỉ có thể ra hai giá trị khác nhau trong sai số cho phép. UDAF mà `merge` không kết hợp được thì kết quả cũng có thể khác.
- `vector_sum`, `vector_avg`: khi hàm đứng sau cùng báo lỗi ở đúng dòng lệch số chiều thì lỗi được báo có thể khác Spark.
- `json_object` có nhiều đối số cùng báo lỗi ở một dòng thì lỗi được báo có thể khác Spark.
- `REPARTITION(n)` chia đúng số dòng cho mỗi partition như Spark và chạy lại vẫn ra kết quả cũ, nhưng dòng cụ thể nào về partition nào thì khác.
- Window `collect_list`, `collect_set`: một đoạn kết quả vượt 256 MB thì câu truy vấn hỏng, Spark vẫn chạy được.
- Window có hàm do JVM tính: cả nhóm phải nằm trong một lô. Cột đối số của một nhóm vượt 256 MB thì câu truy vấn hỏng, Spark vẫn chạy được nhờ đổ đĩa. Tắt `spark.sql.nativeEngine.hostExpressions.enabled` để quay về Spark.
- Window có nhiều hàm do JVM tính cùng báo lỗi trong một nhóm thì lỗi được báo có thể khác Spark. UDAF có tác dụng phụ có thể chạy lại trên các dòng đứng trước dòng lỗi.
- Avro: khối sau giải nén trên 512 MB, hoặc MAP có hơn 8 khoá rơi vào cùng một ô băm thì engine báo lỗi đọc file, Spark vẫn đọc được.
- Avro: bộ lọc đẩy xuống giúp Spark bỏ qua dòng trước khi đổi hết kiểu, nên lỗi tràn số ở dòng bị lọc có thể chỉ engine báo.
- ORC và Avro: một dòng có chuỗi trên 256 MB, mảng trên 16 triệu phần tử (ORC) hoặc 67 triệu phần tử (Avro) thì engine báo lỗi, Spark vẫn đọc được nếu đủ bộ nhớ.
- `initcap`, `lower`: bảng chữ hoa thường của Rust mới hơn, nên dạng sigma cuối từ có thể khác với ký tự vừa thêm vào Unicode.

## 10. Đọc Parquet

Rust giải mã file Parquet, còn byte của file luôn lấy qua `FileSystem` của Spark. Nhờ vậy S3, HDFS và quyền truy cập dùng đúng cấu hình của Spark. Cách chia file thành partition cũng giữ nguyên của Spark.

Có hai lần quyết định. Lúc lập kế hoạch, engine quyết định cho cả bảng. Lúc chạy, từng file được xét riêng: file nào không đọc được thì Spark đọc file đó rồi đưa dữ liệu vào đoạn Rust, theo cột nếu trình đọc trả batch, các file khác không bị ảnh hưởng.

### 10.1. Điều kiện của cả bảng

Thiếu một điều kiện thì Spark đọc cả bảng, mã lý do là `FILE_SCAN`. Bảng có định dạng ngoài Parquet, ORC, AVRO, TEXT, JSON, CSV thì mã là `OPERATOR`.

- Bật `spark.sql.nativeEngine.parquet.enabled`, mặc định là bật.
- Dùng đúng lớp `ParquetFileFormat`, không phải lớp con như của Delta.
- Không đọc cột có kiểu ngoài mục 1, kể cả ở tầng trong của ARRAY, MAP, STRUCT. INTERVAL ANSI và TIME đọc được ở mọi tầng. Collation khác nhị phân không dùng để bỏ row group, cột partition có collation này thì Spark đọc.
- Trong `_metadata`, engine đọc `file_path`, `file_name`, `file_size`, `file_block_start`, `file_block_length`, `file_modification_time`, `row_index`. Có `row_index` thì engine chỉ bỏ cả row group, không bỏ từng trang.
- Đọc theo field ID được, trừ khi ID không phải số nguyên 32 bit.
- Cột thêm sau có giá trị mặc định thì đọc được khi kiểu không lồng nhau. Trường của STRUCT có giá trị mặc định thì Spark đọc.
- Bước đệm CHAR lúc đọc chạy bằng Rust với cột ngoài cùng. Bước kiểm tra độ dài và cột CHAR nằm trong kiểu lồng nhau thì Spark đọc. Không có storage filter.
- Cột VARIANT đọc trọn giá trị. Khi Spark đẩy `variant_get` xuống bước đọc thì Spark đọc.
- Tắt `ignoreCorruptFiles`, `spark.sql.parquet.int96TimestampConversion` và việc đọc file nén kiểu archive.
- Không bị ép chạy trong một task duy nhất.

### 10.2. Điều kiện của từng file

Cột được tìm theo tên, chỉ phân biệt hoa thường khi bật `spark.sql.caseSensitive`. Cột không có trong file nhận null. Tìm thấy từ hai cột cho một tên thì Spark đọc file.

| Kiểu Spark | Kiểu trong file |
|---|---|
| BOOLEAN | BOOLEAN |
| TINYINT, SMALLINT, INT | INT32 không chú thích hoặc số nguyên có dấu |
| BIGINT | INT64 không chú thích hoặc số nguyên có dấu |
| FLOAT, DOUBLE | FLOAT, DOUBLE |
| STRING, BINARY | BYTE_ARRAY, trừ DECIMAL |
| DATE | INT32 có chú thích DATE |
| TIMESTAMP | INT64 TIMESTAMP(MICROS, UTC), TIMESTAMP(MILLIS, UTC), TIMESTAMP_MICROS, TIMESTAMP_MILLIS, INT96 |
| TIMESTAMP_NTZ | INT64 TIMESTAMP(MICROS, không UTC), TIMESTAMP(MILLIS, không UTC) |
| DECIMAL(p, s) | DECIMAL cùng p và s, lưu bằng INT32, INT64 hoặc FIXED_LEN_BYTE_ARRAY tối đa 16 byte |
| ARRAY | Nhóm LIST ba lớp, hoặc dạng hai lớp cũ của Spark |
| MAP | Nhóm MAP hoặc MAP_KEY_VALUE, khoá `required` |
| STRUCT | Nhóm không chú thích, có ít nhất một trường cần đọc. Trường thiếu nhận null |
| VARIANT | Nhóm chỉ gồm `value` và `metadata` kiểu BYTE_ARRAY `required`. Dạng shred thì Spark đọc |
| TIME(p) | INT64 TIME(MICROS) hoặc TIME(NANOS), cắt theo độ chính xác p |
| SMALLINT, INT, BIGINT, DECIMAL(20, 0) | UINT_8, UINT_16, UINT_32, UINT_64 theo thứ tự; INT cũng đọc được UINT_8 |
| INTERVAL năm tháng, INTERVAL ngày giờ | INT32, INT64 không chú thích hoặc số nguyên có dấu |

Khi Spark dùng bộ đọc vector, engine còn nhận các cặp nới kiểu:

| Kiểu trong file | Kiểu Spark |
|---|---|
| INT32 | BIGINT, DOUBLE, DECIMAL(p, s) có p - s từ 10 |
| INT64 | DECIMAL(p, s) có p - s từ 20 |
| FLOAT | DOUBLE |
| DECIMAL | DECIMAL có số chữ số trước và sau dấu phẩy đều không giảm |
| DATE | TIMESTAMP_NTZ |

Giá trị INT32 vượt miền của TINYINT hoặc SMALLINT bị cắt bớt bit cao như Spark.

File thiếu mọi trường cần đọc hoặc thiếu trường `NOT NULL` của STRUCT, và mảng MAP hoặc mảng ba lớp không null ghi theo dạng cũ, do Spark đọc. Khi câu truy vấn đọc cột lồng nhau, engine chỉ bỏ qua cả row group, không bỏ từng trang.

Cặp kiểu khác, file mã hoá, codec ngoài SNAPPY, GZIP, ZSTD, LZ4_RAW và không nén đều do Spark đọc.

File do `parquet-mr` trước bản 1.8 ghi cũng do Spark đọc, vì các bản đó ghi sai chuỗi và kích thước cột. File thiếu một cột `NOT NULL` cũng vậy, để Spark báo lỗi của nó.

Ngày giờ theo lịch cũ do engine đọc, chế độ chọn theo metadata từng file như Spark. Spark đọc file khi:

- Chế độ `EXCEPTION` mà cột cần đọc có giá trị trước mốc đổi lịch.
- Chế độ `LEGACY` mà có giá trị trước năm 1, hoặc múi giờ ghi trong file không có trong bảng của Spark.

Một batch chứa tối đa 256 MB chuỗi, tính cả khi dòng nào cũng là chuỗi dài nhất trong từ điển hoặc trong trang `DELTA_BYTE_ARRAY`. File có thân trang khai sai số giá trị thì câu truy vấn hỏng như file hỏng, không làm sập executor.

### 10.3. Bỏ qua row group và trang

Engine so các điều kiện `= < <= > >= IN` và `IS NOT NULL` với min, max và số null của row group. Chỉ dùng cho số nguyên, DATE, STRING và BINARY. Không chắc chắn thì phải đọc row group. Tắt `spark.sql.parquet.filterPushdown` thì không bỏ qua gì, tắt `spark.sql.parquet.filterPushdown.date` thì không bỏ qua theo DATE.

Điều kiện trên cột ngày giờ đang đổi lịch không dùng để bỏ row group hay trang.

Trong row group phải đọc, engine dùng chỉ mục trang của file để bỏ tiếp những trang chắc chắn không có dòng khớp, với cùng các điều kiện và kiểu dữ liệu trên. File không có chỉ mục hoặc chỉ mục hỏng thì đọc cả row group, không báo lỗi.

Khi file có bloom filter, engine dùng tiếp cho `=` và `IN` trên cùng các kiểu đó, theo `parquet.filter.bloom.enabled`. Spark còn dùng từ điển, nên có thể bỏ qua nhiều dòng hơn. Kết quả giống nhau, nhưng ở chế độ ANSI một phép tính có thể báo lỗi ở dòng mà bên kia đã bỏ qua.

### 10.4. Lỗi đọc file

- Lỗi lúc mở file, gồm cả file thiếu hoặc hỏng phần cuối: Spark đọc lại file đó và báo lỗi của nó.
- Bật `ignoreMissingFiles` thì file bị xoá được bỏ qua, kể cả khi đang đọc dở.
- Đọc theo field ID mà ID trùng nhau, tên nhập nhằng hoặc file không có ID nào thì Spark đọc file đó.
- Lỗi sau khi đã mở được file, kể cả khi chưa trả dòng nào: câu truy vấn hỏng với điều kiện `FAILED_READ_FILE` và đường dẫn file như Spark.

### 10.5. TEXT, JSON và CSV

Đặt `spark.sql.nativeEngine.text.enabled` là `false` để tắt. Engine đọc file một lần. Gặp dòng không chắc đọc giống Spark thì từ batch có dòng đó tới hết đoạn file do Spark đọc nốt, câu truy vấn không phải chạy lại.

| Định dạng | Engine đọc khi |
|---|---|
| TEXT | Một cột STRING, kể cả `wholetext` |
| JSON | Mỗi dòng một bản ghi hoặc `multiLine`. Kiểu BOOLEAN, số nguyên, DOUBLE, DECIMAL, STRING, DATE, TIMESTAMP, TIMESTAMP_NTZ, ARRAY, MAP khoá STRING, STRUCT |
| CSV | Mỗi dòng một bản ghi hoặc `multiLine`. Kiểu BOOLEAN, số nguyên, số thực, DECIMAL, STRING, DATE, TIMESTAMP, TIMESTAMP_NTZ, có hoặc không có dòng tiêu đề, cả ba chế độ xử lý bản ghi hỏng |

- `dateFormat`, `timestampFormat`, `timestampNTZFormat` được nhận khi là mẫu đọc ở mục 11.3, riêng `dateFormat` không có trường giờ, phút, giây, AM, PM hay múi giờ.
- Spark đọc cả bảng khi có bảng mã ngoài UTF-8, ISO-8859-1, US-ASCII, có `locale`, mẫu ngày giờ khác hoặc tuỳ chọn ngoài danh sách engine biết. TEXT có `encoding` cũng do Spark đọc. DATE và TIMESTAMP của CSV cần `timeParserPolicy` là `CORRECTED`.
- File nén `.gz`, `.deflate`, `.zst`, `.bz2`, `.snappy`, `.lz4` do engine đọc. Loại nén khác do Spark đọc. File `.bz2` bị Spark cắt thành nhiều đoạn, `.snappy` và `.lz4` khi `io.compression.codec.*.buffersize` nhỏ hơn 256 KB cũng do Spark đọc. JSON và CSV nén mà câu truy vấn có bộ lọc đẩy xuống được đọc thử hết trước khi trả dòng đầu, gặp dòng khó thì Spark đọc cả file.
- Dòng JSON là một object bình thường được đọc thẳng từ byte. Dòng có ký tự thoát, bản ghi hỏng, mảng ở gốc đi qua bộ đọc đầy đủ, chậm hơn nhưng cùng quy tắc.
- Spark đọc nốt đoạn file từ dòng có: ngày giờ khác dạng `yyyy-MM-dd[THH:mm:ss[.f]]`, byte sai UTF-8, phần tử sai kiểu của ARRAY không phải STRUCT, dấu ngoặc kép sau khoảng trắng ở đầu ô CSV, bản ghi hỏng ở chế độ `FAILFAST`, hoặc dòng dài hơn 256 MB.
- File `multiLine` không đọc tiếp từ giữa được. CSV có bộ lọc đẩy xuống và mọi file JSON `multiLine` được đọc thử hết trước khi trả dòng đầu. JSON `multiLine` có bản ghi hỏng, CSV `multiLine` có dòng chỉ gồm khoảng trắng, dấu ngoặc kép chưa đóng hoặc `\r` đứng riêng thì Spark đọc cả file.

### 10.6. ORC

Đặt `spark.sql.nativeEngine.orc.enabled` là `false` để tắt. Engine đọc theo stripe, nén NONE, ZLIB, SNAPPY, LZ4, ZSTD. Cách ghép cột theo tên hoặc theo vị trí (`_col0`, `orc.force.positional.evolution`) như Spark. Cột không có trong file nhận giá trị mặc định lúc thêm cột, không có thì null.

Kiểu đọc được: BOOLEAN, số nguyên, FLOAT, DOUBLE, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ, TIME, INTERVAL ANSI, ARRAY, MAP, STRUCT. File có CHAR, VARCHAR đọc được khi cột của bảng là STRING. Khi Spark dùng bộ đọc vector, engine còn nhận số nguyên và DECIMAL trong file hẹp hơn kiểu của bảng.

- Bỏ qua stripe và nhóm dòng theo min, max khi bật `spark.sql.orc.filterPushdown`, với số nguyên, DATE, STRING nhị phân, FLOAT, DOUBLE. Chưa dùng bloom filter. Chỉ mục ghi sai vị trí thì đọc cả stripe.
- Spark đọc cả bảng khi có: timestamp nano, VARIANT, giá trị mặc định ở trường lồng nhau hoặc ở kiểu phức hợp, điều kiện lọc so với NaN hoặc -0.0, `ignoreCorruptFiles`, `ignoreMissingFiles`, `orc.proleptic.gregorian*`, `orc.skip.corrupt.data`, `orc.tolerate.missing.schema`, `orc.max.file.length`.
- Spark đọc từng file khi: cặp kiểu khác, cột CHAR có điều kiện lọc, cột FLOAT, DOUBLE có điều kiện lọc mà stripe chứa NaN hoặc -0.0, file có UNION, `timestamp with local time zone` hoặc timestamp nano, file giao dịch của Hive, trùng tên cột khi không phân biệt hoa thường, ghép theo vị trí mà có STRUCT, file mã hoá.
- Spark đọc file có DATE trước 15/10/1582, có TIMESTAMP trước năm 1900 (múi giờ có đổi giờ) hoặc trước 1582, và file ghi ở múi giờ khác múi giờ của JVM. Engine xét theo thống kê của stripe, chỉ khi câu truy vấn cần cột đó.

### 10.7. Avro

Đặt `spark.sql.nativeEngine.avro.enabled` là `false` để tắt. Codec đọc được: null, deflate, snappy, zstandard. Đoạn file được cắt theo sync marker như `DataFileReader`. Trường ghép theo tên, cột không có trong file nhận null.

Kiểu đọc được: BOOLEAN, INT, BIGINT, FLOAT, DOUBLE, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ, INTERVAL ANSI, TIME, ARRAY, MAP khoá STRING, STRUCT. Union được đọc như `AvroDeserializer`. INTERVAL nhận ra qua thuộc tính `spark.sql.catalyst.type`, TIME qua loại logic `time-micros`.

- Spark đọc cả bảng khi có: `avroSchema`, `avroSchemaUrl`, `positionalFieldMatching`, `recursiveFieldMaxDepth`, `enableStableIdentifiersForUnionType`, TINYINT, SMALLINT, CHAR, VARCHAR, chuỗi có collation, cột có giá trị mặc định, `ignoreCorruptFiles`, `ignoreMissingFiles`.
- Spark đọc từng file khi: codec khác, schema đệ quy, cặp kiểu khác, DECIMAL khác số chữ số lẻ, khung khối bất thường.

## 11. Hàm

Thuộc đợt 5. Hàm nhận chuỗi thì chuỗi phải có collation `UTF8_BINARY`, trừ các hàm ở mục 3.2. Hàm không có trong mục này do Spark chạy với mã `EXPRESSION`.

Cột "Lỗi" cho biết khi nào hàm báo lỗi: "Không" là không bao giờ, "Luôn" là kể cả khi tắt ANSI, "ANSI" là theo `spark.sql.ansi.enabled`.

### 11.1. Hàm chuỗi

| Hàm Spark | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `length`, `octet_length`, `bit_length` | STRING hoặc BINARY | Không |
| `upper`, `lower` | Bật `spark.sql.icu.caseMappings.enabled` (mặc định bật), ICU theo Unicode 17 | Không |
| `trim`, `ltrim`, `rtrim` | Một hoặc hai đối số | Không |
| `normalize` | STRING mặc định. Batch có ký tự ngoài bảng Unicode ổn định hoặc byte hỏng do JVM tính lại | Luôn |
| `substring`, `left`, `reverse`, `overlay` | STRING hoặc BINARY. `reverse` nhận cả ARRAY | Không |
| `initcap` | Như `upper` | Không |
| `concat` | Mọi đối số cùng là STRING, cùng là BINARY hoặc cùng một kiểu ARRAY, ít nhất một đối số | Không |
| `concat_ws` | STRING và ARRAY\<STRING\> | Không |
| `like`, `ilike` | Mẫu là hằng khác null, đúng UTF-8 và đúng cú pháp ký tự thoát | Không |
| `contains`, `startswith`, `endswith` | STRING hoặc BINARY | Không |
| `split_part` | Số thứ tự là hằng khác 0 | Không |
| `replace`, `translate`, `substring_index`, `repeat`, `space` | STRING | Không |
| `lpad`, `rpad` | STRING hoặc BINARY | Không |
| `instr` có vị trí bắt đầu, có số lần | – | Luôn, khi số lần không dương |
| `jaro_winkler_similarity` | – | Không |
| `instr`, `locate`, `find_in_set`, `levenshtein`, `ascii`, `chr`, `soundex` | – | Không |
| `hex` | BIGINT, STRING, BINARY | Không |
| `unhex` | – | Không |
| `unbase64`, `to_binary` với hex hoặc base64 | – | Luôn, trừ `try_to_binary` |
| `base64` | – | Không |
| `md5`, `sha1`, `crc32` | – | Không |
| `sha2` | Độ dài là hằng 0, 224, 256, 384 hoặc 512 | Không |
| `hash`, `xxhash64` | Mọi kiểu ở mục 1 | Không |
| `xxh3_64`, `xxh3_128` | STRING hoặc BINARY | Không |
| `rlike`, `regexp_like`, `regexp_count` | Mẫu là hằng nằm trong danh sách bên dưới | Không |
| `regexp_extract` | Như trên, số nhóm là hằng | Không |
| `regexp_replace` | Như trên, chuỗi thay là hằng, vị trí bắt đầu là 1 | Không |
| `split(...)[i]`, `element_at(split(...), i)` | Như trên, `i` và giới hạn là hằng, ANSI tắt | Không |
| `split` | Mẫu là hằng như trên. Mẫu rỗng thì phải tắt cấu hình cũ về cắt phần dư | Không |
| `regexp_instr` | Mẫu là hằng như trên | Không |
| `regexp_extract_all` | Mẫu là hằng như trên và không khớp được chuỗi rỗng, số nhóm là hằng hợp lệ | Không |
| `format_string`, `printf` | Mẫu là hằng chỉ gồm `%s %d %x %X %o %b %%` với cờ `-`, `0`, `+`, dấu phẩy và độ rộng tối đa 1000. `%s` nhận chuỗi, số nguyên và BOOLEAN | Không |
| `get_json_object` | Đường dẫn là hằng | Không |
| `json_array_length`, `json_object_keys`, `json_typeof` | – | Không |
| `json_array` | BOOLEAN, số nguyên, STRING, NULL; trả STRING; không `FORMAT JSON` | Không |
| `json_value` | Đường dẫn là hằng. RETURNING: STRING, BOOLEAN, số, DECIMAL, DATE. DEFAULT là hằng khác null cùng kiểu | Luôn, khi có ERROR |
| `json_query` | Đường dẫn là hằng, trả STRING | Luôn, khi có ERROR |
| `json_exists` | Đường dẫn là hằng | Luôn, khi có ERROR |
| `json_object` | Khoá STRING không null. Giá trị BOOLEAN, số, DECIMAL, DATE, STRING. FLOAT, DOUBLE cần Java 19 trở lên. Không `FORMAT JSON` của người dùng | Không |
| `parse_url`, `try_parse_url` | URL thông dụng; URL hiếm do JVM tính cả batch | Luôn, chỉ `parse_url` |
| `from_base32` | Chuỗi Base32 chuẩn; chuỗi khác do JVM tính cả batch | Luôn |
| `hmac`, `farm_fingerprint` | – | Luôn, khi sai thuật toán |
| `aes_encrypt` | ECB, hoặc CBC và GCM có IV | Luôn |
| `aes_decrypt`, `try_aes_decrypt` | ECB, CBC, GCM. Bản Rust dùng bảng tra, thời gian chạy phụ thuộc dữ liệu | Luôn, chỉ `aes_decrypt` |
| `to_csv` | STRUCT không lồng gồm BOOLEAN, số, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ, TIME, INTERVAL ANSI, với các option ở mục 18.1. FLOAT, DOUBLE cần Java 19 trở lên | Không |
| `from_json` | STRUCT, ARRAY, MAP khoá STRING lồng nhau tối đa 32 tầng, gồm BOOLEAN, số, STRING, DATE, TIMESTAMP, TIMESTAMP_NTZ. Chế độ PERMISSIVE, FAILFAST, có hoặc không có cột bản ghi hỏng, mẫu ngày giờ như mục 10.5. Dòng khó và bản ghi hỏng ở FAILFAST do JVM tính lại | Không |
| `from_csv` | Các kiểu và tuỳ chọn như đọc file CSV, PERMISSIVE và FAILFAST. Chuỗi rỗng, có xuống dòng, có chú thích do JVM tính lại | Không |
| `to_json` | Option chỉ gồm `ignoreNullFields`, `timeZone`, `dateFormat`, `timestampFormat`, `timestampNTZFormat` với mẫu mà `date_format` nhận, `sortKeys`, `writeNonAsciiCharacterAsCodePoint`, `lineSep` khác rỗng, `pretty` là false; khoá MAP không lồng nhau, không có INTERVAL, TIME, `timeParserPolicy` khác LEGACY. FLOAT, DOUBLE cần Java 19 trở lên | Không |
| `url_encode`, `url_decode`, `try_url_decode` | – | Luôn, chỉ `url_decode` |
| `encode`, `decode` với bảng mã | Bảng mã là hằng `utf-8`, `us-ascii` hoặc `iso-8859-1` | Luôn, khi ký tự không đổi được |
| `is_valid_utf8`, `make_valid_utf8`, `validate_utf8`, `try_validate_utf8` | – | Luôn, chỉ `validate_utf8` |
| `quote`, `luhn_check`, `base32`, `bin` | – | Không |
| `elt`, `conv` | – | ANSI |
| `format_number` | Số nguyên hoặc DECIMAL. Số chữ số là hằng tối đa 340, hoặc mẫu hằng chỉ gồm `#`, `0`, dấu phẩy và một dấu chấm | Không |
| `to_number`, `try_to_number` | Mẫu là hằng, có chữ số trước dấu thập phân nếu có chữ số sau nó | Luôn, chỉ `to_number` |
| `to_char`, `to_varchar` trên số | Mẫu là hằng | Không |
| `mask` | Mỗi ký tự thay là hằng một ký tự hoặc null | Không |

`left` và `right` được Spark đổi thành `substring` trước khi tới engine. Một số mẫu `like` được Spark đổi thành `startswith`, `endswith`, `contains` hoặc `=`. `ilike` được đổi thành `like` trên `lower`.

**Biểu thức chính quy.** Spark dùng `java.util.regex`, Rust dùng crate `regex`. JVM phân tích mẫu theo danh sách cho phép, viết lại thành các khoảng ký tự tường minh rồi mới gửi. Gặp phần không chắc giống nhau thì cả biểu thức để Spark chạy.

- Nhận: ký tự thường, `.`, `|`, lớp `[...]`, `\d \w \s` và dạng viết hoa, `\t \n \r \f \xhh \uhhhh`, `\Q...\E`, `^`, `$`, `\A`, `\z`, `\Z`, nhóm `(...)` và `(?:...)`, lượng từ tham lam và lười, cờ `(?i)` và `(?s)` ở đầu mẫu.
- Để Spark: `\b`, `\p{...}`, `\h`, `\v`, `\R`, lookaround, tham chiếu ngược, nhóm có tên, lượng từ chiếm hữu, lớp lồng nhau và phép `&&`, lượng từ đặt trên một nhóm có thể khớp rỗng hoặc lặp có giới hạn quá 16 lần, lượng từ quá 1000 lần, nhóm lồng quá 10 tầng, lớp có quá 64 khoảng ký tự, mẫu dài hơn 500 ký tự.
- `$` và `\Z` chỉ được đứng cuối một nhánh ngoài cùng, và phần đứng trước không được kết thúc bằng `\r`.
- `regexp_extract` và `regexp_replace` lấy giá trị nhóm thì nhóm đó không được nằm trong phần bị lặp, cũng không được đứng sau một nhánh kết thúc bằng `$`.
- Nhóm lặp không giới hạn như `(\.\d+)*` làm Java tràn ngăn xếp khi chuỗi lặp hàng nghìn lần. Engine không bị giới hạn đó nên trả kết quả thay vì lỗi.
- Mẫu khớp được chuỗi rỗng chỉ chạy bằng Rust ở `rlike` và `regexp_extract`.

### 11.2. Hàm số

| Hàm Spark | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `round`, `bround` | Số chữ số là hằng khác null | ANSI, chỉ với số nguyên |
| `ceil`, `floor` | Số chữ số, nếu có, là hằng khác null | ANSI, chỉ khi kết quả là BIGINT |
| `sqrt`, `signum` | – | Không |
| `greatest`, `least` | Cùng một kiểu ở mục 1, trừ kiểu chứa MAP | Không |
| `isnan`, `nanvl`, `width_bucket` | – | Không |
| `gcd`, `lcm`, `truncate`, `pi`, `e` | – | ANSI |
| `bitmap_bit_position`, `bitmap_bucket_number`, `bitmap_count`, `bitmap_and`, `bitmap_or`, `bitmap_xor`, `bitmap_andnot` | – | Không |
| `vector_inner_product`, `vector_l2_distance`, `vector_cosine_similarity`, `vector_norm`, `vector_normalize` | ARRAY\<FLOAT\> | Luôn, khi hai mảng khác độ dài |
| `ln`, `log2`, `log10`, `rint`, `degrees`, `radians`, `factorial` | – | Không |
| `exp`, `expm1`, `log1p`, `pow`, `log` có cơ số, `asinh`, `acosh`, `atanh` | – | Không |
| `asin`, `acos`, `atan`, `sinh`, `cosh`, `hypot`, `atan2` | JVM không thay hàm bằng lệnh riêng của CPU, ví dụ `atan2` cần Java dưới 26 | Không |
| `bit_count`, `bit_get` | – | Luôn, chỉ `bit_get` khi vị trí ngoài phạm vi |
| `&`, `\|`, `^`, `~`, `shiftleft`, `shiftright`, `shiftrightunsigned` | – | Không |

- Làm tròn DECIMAL với số chữ số âm mà kết quả cần hơn 38 chữ số thì Spark chạy, làm tròn số nguyên với số chữ số dưới −400 cũng vậy. Làm tròn số thực chỉ chạy bằng Rust khi số chữ số từ −400 đến 300.
- `ln`, `log2`, `log10` giống Spark từng bit vì Spark tính chúng bằng `StrictMath`, một thuật toán cố định.
- Các hàm mũ và lượng giác được tính theo thuật toán fdlibm mà Java quy định nên giống Spark từng bit.
- `sin`, `cos`, `tan`, `tanh`, `cbrt` và các hàm dựa trên chúng (`sec`, `csc`, `cot`) do Spark chạy, vì kết quả của Java phụ thuộc CPU.

### 11.3. Hàm ngày giờ

| Hàm Spark | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `year`, `quarter`, `month`, `day`, `dayofweek`, `weekday`, `dayofyear`, `weekofyear` | – | Không |
| `last_day`, `datediff`, `add_months` | – | Luôn |
| `date_add`, `date_sub` | – | Luôn, trừ bản `try_` |
| `trunc`, `date_trunc` | Định dạng là hằng khác null; định dạng sai thì đối số kia không được có khả năng báo lỗi | Luôn |
| `make_date`, `next_day` | – | ANSI |
| `hour`, `minute`, `second`, `extract(second ...)` | – | Không |
| `unix_seconds`, `unix_millis`, `unix_micros`, `unix_date`, `date_from_unix_date`, `timestamp_micros` | – | Không |
| `timestamp_seconds` | – | Luôn |
| `time_bucket` | TIMESTAMP, TIMESTAMP_NTZ với INTERVAL ANSI | Luôn |
| `make_timestamp`, `make_timestamp_ltz`, `make_timestamp_ntz` và bản `try_` | Múi giờ, nếu có, là hằng hợp lệ | ANSI |
| `window`, `window_time` | – | Không |
| TIMESTAMP cộng, trừ `make_interval(...)` | Mọi đối số là hằng | Luôn, trừ `try_add` |
| `timestamp_millis` | – | Luôn |
| `timestampadd`, `timestampdiff` | Đơn vị từ MICROSECOND đến YEAR, kể cả `DAYOFYEAR` với `timestampadd` | Luôn |
| `months_between` | Đối số thứ ba là hằng khác null | Không |
| `date_format`, `to_char` trên TIMESTAMP và TIME | Mẫu là hằng, ghép từ `y M L d D Q q E a H h k K m s S`, chữ trong dấu nháy và dấu câu; TIMESTAMP thêm được `X x Z O VV` và đoạn `[]`; `spark.sql.legacy.timeParserPolicy` khác `LEGACY`. TIME chỉ nhận trường giờ | Không |
| `to_timestamp`, `to_date`, `to_timestamp_ntz`, `unix_timestamp`, `to_unix_timestamp` trên STRING có định dạng, cả bản `try_` và kết quả nano giây | Định dạng là hằng, ghép từ `y M d H k h K m s a S X Z`, chữ trong dấu nháy, dấu ngăn cách `-`, `.`, `:`, `/`, `_`, dấu phẩy, khoảng trắng và đoạn `[]` lồng tối đa bốn lớp; mỗi trường tối đa một lần, `a` đi cùng `h` hoặc `K`. `timeParserPolicy` khác `LEGACY`. TIME chỉ nhận `HH mm ss`, phần lẻ đứng cuối | ANSI |
| `unix_timestamp`, `to_unix_timestamp` trên DATE, TIMESTAMP, TIMESTAMP_NTZ | Đối số định dạng là hằng | Luôn, chỉ với DATE |
| `from_unixtime` | Mẫu như `date_format` trên TIMESTAMP, `timeParserPolicy` khác `LEGACY` | Không |
| `from_utc_timestamp`, `to_utc_timestamp` | Múi giờ là hằng khác null và hợp lệ | Luôn |
| `convert_timezone` | Hai múi giờ là hằng khác null và hợp lệ | Luôn |
| `dayname`, `monthname` | DATE | Không |

Tên vùng múi giờ nằm trong chuỗi, ví dụ `2021-03-14 02:30:00 America/New_York`, được hỏi JVM lúc chạy rồi nhớ lại, nên cũng dùng dữ liệu múi giờ của Java.

Quy tắc đổi giờ lấy từ Java rồi gửi sang Rust cùng kế hoạch, nên hai bên luôn dùng chung một bản dữ liệu múi giờ. Biểu thức có múi giờ khác múi giờ phiên lúc lập kế hoạch do Spark chạy, mã `EXPRESSION`.

### 11.4. Hàm trên ARRAY, MAP và STRUCT

| Hàm Spark | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `array`, `named_struct`, `struct`, `map` | Ít nhất một đối số | Luôn, chỉ `map` khi khoá null hoặc trùng |
| `a[i]`, `element_at` | Không có giá trị mặc định khi vượt phạm vi | ANSI; `element_at` với số 0 thì luôn lỗi |
| `m[k]`, `s.truong`, `mang_struct.truong` | – | Không |
| `size`, `cardinality`, `map_keys`, `map_values`, `map_entries` | – | Không |
| `map_from_arrays`, `map_from_entries`, `map_concat` | Khoá FLOAT, DOUBLE thì không được tắt chuẩn hoá khoá | Luôn |
| `str_to_map` | Hai dấu ngăn là hằng ASCII, không có ký tự đặc biệt của biểu thức chính quy | Luôn |
| `array_contains`, `array_position`, `array_min`, `array_max`, `array_remove`, `arrays_overlap`, `array_distinct`, `array_union`, `array_intersect`, `array_except` | Phần tử không chứa MAP | Không |
| `sort_array` | Như trên, chiều sắp là hằng | Không |
| `array_join`, `array_compact`, `arrays_zip`, `reverse` | – | Không |
| `slice`, `concat`, `flatten`, `array_repeat`, `array_insert`, `trim_array` | – | Luôn, khi vị trí sai hoặc mảng quá dài |
| `sequence` | Số nguyên; DATE, TIMESTAMP với bước là hằng | Luôn, khi bước sai chiều |
| `transform`, `filter`, `exists`, `forall`, `aggregate`, `zip_with` | Thân hàm chỉ gồm biểu thức engine hỗ trợ | Theo thân hàm |
| `map_filter`, `transform_values`, `transform_keys`, `map_zip_with` | Như trên | Theo thân hàm; `transform_keys` lỗi khi khoá null hoặc trùng |
| `array_sort` | Hàm so mặc định, hoặc hàm so chỉ xếp tăng hay giảm | Không |

- `spark.sql.mapKeyDedupPolicy` và `spark.sql.legacy.sizeOfNull` được theo đúng.
- `array()`, `struct()`, `map()` không đối số do Spark chạy.

### 11.5. Hàm theo vị trí dòng

`monotonically_increasing_id`, `spark_partition_id`, `rand`, `randn`, `uniform` trên số nguyên và `uuid` cho đúng dãy giá trị của Spark. Điều kiện:

- Nằm trong `ProjectExec`, một mình hoặc trong phép tính đơn giản mà dòng nào cũng tính tới hàm.
- Bên dưới, sau các `ProjectExec` và `FilterExec`, là shuffle hoặc nguồn dữ liệu, để thứ tự dòng giống Spark.
- Hạt giống và hai biên của `uniform` là hằng.

Các hàm này phải thấy trọn partition nên chạy ở đoạn riêng, phía trên phần đọc Parquet.

### 11.6. Biểu thức Spark tự chèn

Khi tối ưu, Spark chèn thêm vài biểu thức không có trong câu SQL. Engine nhận: chuẩn hoá NaN và số 0 âm (`NormalizeNaNAndZero`), đổi qua lại giữa DECIMAL và BIGINT (`UnscaledValue`, `MakeDecimal`), đếm giá trị khác null của `df.na.drop` (`AtLeastNNonNulls`). `might_contain` với bộ lọc mà Spark dựng để lọc sớm trước khi nối cũng chạy bằng Rust, trừ bộ lọc hỏng hoặc phiên bản lạ thì JVM tính. Khi ghi vào bảng, engine nhận cả bước đổi kiểu có kiểm tra tràn (`CheckOverflowInTableInsert`) và bước đệm, kiểm tra độ dài của CHAR, VARCHAR dài tối đa 65536 ký tự.

### 11.7. INTERVAL và TIME

| Biểu thức | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `+`, `-`, đổi dấu, `abs` giữa các INTERVAL | – | Luôn |
| So sánh, `IN`, `COALESCE`, `IF`, `CASE`, `greatest`, `least`, `hash`, `xxhash64` | – | Theo biểu thức con |
| INTERVAL nhân với số | Số nguyên, số thực, DECIMAL tối đa 28 chữ số (năm tháng) hoặc 19 chữ số (ngày giờ) | Luôn |
| INTERVAL chia cho số | Số nguyên, số thực | Luôn |
| DATE, TIMESTAMP cộng trừ INTERVAL; hiệu hai DATE, hai TIMESTAMP | Tắt `spark.sql.legacy.interval.enabled` | Luôn |
| `make_ym_interval`, `make_dt_interval`, `extract` | – | Luôn, chỉ hai hàm đầu |
| `make_time`, `hour`, `minute`, `second` trên TIME | – | Luôn, chỉ `make_time` |
| TIME cộng trừ INTERVAL, hiệu hai TIME | – | Luôn |
| `time_diff`, `time_trunc` | Đơn vị là hằng hợp lệ | Không |
| `CAST` sang STRING, hoặc sang kiểu cùng loại rộng hơn | – | Không |
| `CAST` số nguyên, DECIMAL sang INTERVAL | DECIMAL tối đa 32 chữ số (năm tháng) hoặc 23 chữ số (ngày giờ), không phải `try_cast` | Luôn |
| `CAST` INTERVAL, TIME sang số nguyên, DECIMAL | INTERVAL thì không phải `try_cast` | Luôn với INTERVAL, ANSI với TIME |
| `CAST` STRING sang TIME, `to_time`, `try_to_time` | Định dạng, nếu có, là hằng chỉ gồm trường giờ | ANSI, riêng `to_time` thì luôn |
| `try_add`, `try_subtract`, `try_multiply`, `try_divide` | `try_divide` cho DECIMAL thì Spark | Không |
| `time_from_*`, `time_to_*` | – | Luôn |
| `sum`, `avg` trên INTERVAL; `min`, `max`, `first`, `last` trên cả hai | – | Luôn, chỉ `sum` và `avg` |

`CAST` STRING sang INTERVAL năm tháng, ngày giờ chạy bằng Rust với chuỗi chỉ gồm số, ví dụ `1-2` hay `3 04:05:06`. Chuỗi có chữ `INTERVAL` hoặc sai dạng thì JVM tính lại cả batch.

Để Spark chạy: `CAST` từ TIME sang TIME ít chữ số hơn, `current_time`.

### 11.8. VARIANT

| Biểu thức | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `parse_json`, `try_parse_json` | – | Luôn, chỉ `parse_json` |
| `is_variant_null`, `is_valid_variant`, `schema_of_variant` | – | Luôn |
| `to_json(VARIANT)` | Java 19 trở lên, không có tuỳ chọn | Luôn |
| `variant_get`, `try_variant_get` | Đường dẫn là hằng đúng cú pháp. Kiểu đích: BOOLEAN, số, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ, VARIANT, ARRAY, STRUCT, MAP khoá STRING | Luôn, chỉ `variant_get` |
| `CAST` từ VARIANT | Kiểu đích như trên | ANSI và LEGACY |
| `CAST` sang VARIANT | Nguồn là kiểu vô hướng ở dòng trên, hoặc ARRAY theo điều kiện của `to_variant_object` | Chỉ với ARRAY |
| `canonicalize_variant` mà Spark chèn khi `GROUP BY` VARIANT | – | Luôn |
| `variant_explode`, kể cả bản `outer` và tham số `recursive` | – | Luôn |
| `variant_insert`, `variant_set`, `variant_array_append` và các bản `try_` | Đường dẫn hằng phải đúng cú pháp | Luôn, trừ bản `try_` |
| `variant_delete`, `variant_pick`, `variant_strip_nulls` | Như trên | Luôn |
| `to_variant_object`, `variant_from_arrays`, `variant_from_entries` | Giá trị không chứa TIME, INTERVAL, timestamp nano, CHAR, VARCHAR; lồng tối đa 32 tầng | Luôn |

JSON sai cú pháp, giá trị gần 16 MB trở lên và mọi lỗi của giá trị VARIANT hỏng đều do JVM tính lại cả batch. Batch có nhiều JSON sai trong `try_parse_json` vì thế chậm hơn.


### 11.9. INTERVAL lịch

| Biểu thức | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `make_interval`, `try_make_interval` | – | ANSI, chỉ `make_interval` |
| `+`, `-`, đổi dấu, nhân chia với DOUBLE, `try_add`, `try_subtract`, `try_multiply`, `try_divide` | – | ANSI |
| `extract` | – | Luôn |
| `CAST` với STRING, cả hai chiều | Không phải CHAR, VARCHAR | Không |
| DATE, TIMESTAMP, TIMESTAMP_NTZ cộng trừ INTERVAL lịch, kể cả khi là cột | – | Luôn |
| Hiệu hai DATE, hai TIMESTAMP | Bật `spark.sql.legacy.interval.enabled` | Không |
| `hash`, `xxhash64` | Một đối số, không lồng trong kiểu khác | Không |

Chuỗi có ký tự ngoài ASCII và phép cộng ngày giờ bị tràn do JVM tính lại cả batch.

### 11.10. Timestamp nano

| Biểu thức | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `CAST` với STRING, DATE, TIMESTAMP, TIMESTAMP_NTZ và timestamp nano khác; `CAST` sang TIME | Không phải CHAR, VARCHAR | ANSI |
| `extract(SECOND)`, `unix_seconds`, `unix_millis`, `unix_micros`, `unix_nanos` | – | Luôn |
| `timestamp_nanos` | Đối số là số nguyên | Luôn |
| `date_trunc` | Đơn vị là hằng | Luôn |
| Cộng trừ INTERVAL năm tháng, ngày giờ | Không phải `try_add`, `try_subtract` | Luôn |
| `from_utc_timestamp`, `to_utc_timestamp` | Múi giờ là hằng | Luôn |

Hàm mà Spark tự ép đối số về TIMESTAMP thường, ví dụ `year` hay `hour`, chạy được nhờ `CAST` ở dòng đầu. Để Spark chạy: `CAST` TIME sang timestamp nano, `to_timestamp` có số chữ số lẻ, `date_format`, `timestampadd`, `make_timestamp`, cộng trừ INTERVAL lịch.

### 11.11. XML

| Biểu thức | Điều kiện để chạy bằng Rust | Lỗi |
|---|---|---|
| `from_xml` | Đích là STRUCT gồm BOOLEAN, số, DECIMAL, STRING, DATE, TIMESTAMP, TIMESTAMP_NTZ, STRUCT, ARRAY một tầng. Tuỳ chọn `rowTag`, `attributePrefix`, `valueTag`, `nullValue`, `mode` (PERMISSIVE, FAILFAST), `ignoreSurroundingSpaces`, `excludeAttribute`, `ignoreNamespace`, `wildcardColName`, `columnNameOfCorruptRecord` | Luôn |
| `to_xml` | STRUCT gồm kiểu vô hướng, ARRAY, MAP khoá STRING, STRUCT. FLOAT, DOUBLE cần Java 19. Tuỳ chọn `rowTag`, `attributePrefix`, `valueTag`, `nullValue`, `indent`, `arrayElementName` | Luôn, chỉ khi bộ ghi của Spark lỗi |
| `xpath`, `xpath_*` | Đường dẫn gồm tên thẻ như `a/b`, thêm được `/text()` hay `/@x`. `sum(...)`, `count(...)` chỉ cho hàm trả số và boolean | Luôn |
| `schema_of_xml` | Spark tính sẵn lúc lập kế hoạch | Không |

Tài liệu XML khó, bản ghi hỏng và giá trị không chuẩn làm JVM tính lại cả batch.

## 12. GROUP BY

Engine chạy mọi bước của `HashAggregateExec`, `SortAggregateExec` và `ObjectHashAggregateExec`. Cột trung gian giữ đúng dạng của Spark, nên một bước chạy bằng Rust và bước kia chạy bằng Spark vẫn ghép được với nhau.

- Hàm gộp chạy bằng Rust:
  - `count`; `sum`, `avg` trên mọi kiểu số.
  - `min`, `max`, `first`, `last`, `any_value`, `max_by`, `min_by` trên mọi kiểu phẳng ở mục 1, kể cả `IGNORE NULLS`. `first`, `last`, `any_value` và giá trị của `max_by`, `min_by` nhận thêm ARRAY, MAP, STRUCT. `min`, `max` và khoá thứ tự của `max_by`, `min_by` nhận thêm ARRAY và STRUCT không chứa MAP.
  - `bit_and`, `bit_or`, `bit_xor`.
  - `stddev`, `variance`, `skewness`, `kurtosis`, `covar_pop`, `covar_samp`, `corr` và các biến thể, cùng các hàm `regr_*`.
  - `approx_count_distinct` ở mọi bước, độ chính xác tới 14 bit.
  - `collect_list`, `listagg`, `string_agg`. Phần tử không được chứa MAP. `WITHIN GROUP` sắp theo chính cột đó hoặc theo các cột khác có kiểu phẳng, trừ INTERVAL và TIME.
  - `collect_set` ở bước tính một phần với mọi kiểu. Bước cuối với BOOLEAN, số nguyên, số thực, DATE, TIMESTAMP, TIMESTAMP_NTZ và STRING; kiểu khác do Spark tính, vì thứ tự phần tử theo bảng băm của Spark.
  - `percentile`, `median`, `percentile_cont`, `percentile_disc` trên số, không có cột tần suất. Trên INTERVAL và TIME thì chỉ khi không có khoá nhóm.
  - `percentile_approx`, `approx_percentile` trên số, DECIMAL tối đa 15 chữ số, DATE, TIMESTAMP, INTERVAL và TIME.
  - `bloom_filter_agg` trên BIGINT, INT, SMALLINT, TINYINT, STRING, giống Spark từng byte ở cả hai phiên bản định dạng.
  - `count_min_sketch` trên số nguyên, TIME, STRING, BINARY, tối đa 2^20 ô và 127 hàng, và `schema_of_variant_agg`. Vùng đệm giống Spark từng byte.
  - `mode(cột)` không yêu cầu kết quả cố định và `histogram_numeric`, chỉ khi không có khoá nhóm.
  - `bitmap_or_agg`, `bitmap_and_agg`, `bitmap_xor_agg`, và `bitmap_construct_agg(bitmap_bit_position(...))`.
  - `max_by(x, y, k)`, `min_by(x, y, k)` với k tối đa 10000. Khoá là kiểu phẳng, giá trị nhận thêm ARRAY và STRUCT không chứa MAP. Các khoá bằng nhau có thể ra thứ tự khác Spark khi thiếu bộ nhớ.
  - `collect_union` trên ARRAY của BOOLEAN, số nguyên, số thực, DATE, TIMESTAMP, TIMESTAMP_NTZ, STRING.
  - `PIVOT` với cột xoay BOOLEAN, số, STRING, BINARY, ngày giờ, INTERVAL, ARRAY, STRUCT và tối đa 1000 ô. Giá trị xoay là NaN thì để Spark.
  - `mode(cột, true)` và `mode() WITHIN GROUP` trên kiểu phẳng.
- `COUNT(DISTINCT ...)` và `SUM(DISTINCT ...)` chạy bằng Rust qua các bước gộp mà Spark lập ra.
- `SortAggregateExec` gộp theo luồng: chỉ giữ nhóm đang mở và trả các nhóm theo đúng thứ tự của Spark.
- Khi thiếu bộ nhớ, bước tính một phần trả sớm các nhóm đang có, các bước sau đổ nhóm ra đĩa rồi trộn lại.
- Mệnh đề `FILTER` chạy bằng Rust. Khi đối số có thể báo lỗi và được dùng nhiều lần, trong một hàm như `avg`, `stddev` hoặc giữa nhiều hàm, thì để Spark, vì Spark tính đối số đó cả ở dòng bị loại.
  - `try_sum`, `try_avg`: tràn thì trả null.
- `vector_sum` trên ARRAY của FLOAT, DOUBLE và `vector_avg` trên ARRAY của FLOAT. Lệch số chiều luôn báo lỗi.
- Để Spark chạy: `sum` và `avg` trên DECIMAL quá 28 chữ số khi đi cùng các hàm gom danh sách.
- Đối số có thể báo lỗi mà Spark chỉ tính ở một số dòng thì để Spark: của `first`, giá trị của `max_by`, `min_by`, vế sau của `covar_*`, `corr` khi vế trước có thể null, `y` của `regr_slope`, `regr_intercept` khi `x` có thể null, và các đối số của `count` đứng sau đối số đầu tiên có thể null.
- Khoá nhóm: mọi kiểu ở mục 1. Engine so khoá theo từng bit, nên khoá FLOAT và DOUBLE phải được Spark chuẩn hoá NaN và số 0 âm trước, nếu không thì trả về Spark.
- Không có khoá nhóm thì mỗi lần chạy trả đúng một dòng, kể cả khi không có dữ liệu.
- `sum`, `avg` trên DECIMAL không có khoá nhóm: khi bật whole stage codegen, Spark cho tổng trung gian vượt 38 chữ số và chỉ xét tràn ở cuối. Khi tắt, hoặc khi có khoá nhóm, Spark xét sau mỗi dòng. Engine theo đúng từng trường hợp.

### 12.1. Hàm gộp do JVM giữ vùng đệm

Hàm gộp chưa có bản Rust mà Spark viết bằng `TypedImperativeAggregate` vẫn chạy trong `GROUP BY` của engine: UDAF viết bằng `Aggregator`, các sketch (`hll_*`, `theta_*`, `kll_*`, `tuple_*`), `approx_top_k`, `count_min_sketch` và `schema_of_variant_agg` ngoài điều kiện của mục 12, và `collect_set`, `mode`, `percentile`, `histogram_numeric` với kiểu hoặc cách dùng ngoài danh sách trên.

- Engine giữ bảng khoá, tính các hàm khác và đổ đĩa. JVM giữ đối tượng vùng đệm của từng nhóm và chạy đúng mã của Spark.
- Điều kiện như mục 3.1: đối số tất định, kiểu của các cột đọc và kiểu kết quả có ở mục 1.
- Khi có hàm loại này, bảng khoá bị đổ đĩa từ 128 MB. Phần JVM giữ được ước lượng theo kích thước dạng nhị phân của vài nhóm.
- Đối số có thể báo lỗi mà đi cùng hàm gộp khác thì để Spark, vì thứ tự báo lỗi khác nhau.
- `UserDefinedAggregateFunction` kiểu cũ do Spark chạy.
- Tắt bằng `spark.sql.nativeEngine.hostExpressions.enabled=false`.

## 13. Nối

Spark vẫn chọn cách nối, gom và phát bên dựng như cũ. Engine thay phần dò bảng, trộn và ghép cặp.

| Loại nối | Broadcast hash join | Broadcast nested loop join | Sort merge join | Shuffled hash join |
|---|---|---|---|---|
| INNER | Rust, dựng trái hoặc phải | Rust, dựng trái hoặc phải | Rust | Rust |
| LEFT OUTER | Rust, dựng phải | Rust, dựng trái hoặc phải | Rust | Rust |
| RIGHT OUTER | Rust, dựng trái | Rust, dựng trái hoặc phải | Rust | Rust |
| FULL OUTER | – | Rust, dựng trái hoặc phải | Rust | Rust |
| LEFT SEMI, LEFT ANTI, existence join | Rust, dựng phải | Rust, dựng trái hoặc phải | Rust | Rust, dựng phải |
| `NOT IN` xét null | Rust, dựng phải | – | – | – |
| Subquery vô hướng phải trả tối đa một dòng (left single join) | Rust, dựng phải | Rust, dựng phải | – | Rust, dựng phải |

Nested loop join phải giữ dòng của bên dựng chạy bằng `NativeLoopBuildExec`: Rust ghép cặp và tìm dòng dựng đã khớp ở mỗi partition, JVM gom lại rồi phát dòng dựng còn thiếu ở partition cuối như Spark. Điều kiện có subquery hoặc không tất định thì để Spark, mã `EXPRESSION`.

- Khoá nối và điều kiện phụ dùng được mọi biểu thức ở mục 3, 4 và 11. Mọi cột hai bên phải có kiểu ở mục 1.
- Thứ tự dòng ra giống Spark: theo dòng bên quét, rồi theo thứ tự các dòng cùng khoá trong `HashedRelation`.
- Dòng có khoá null không khớp với dòng nào.
- Trả về Spark với mã `EXPRESSION` khi thứ tự tính của Spark có thể làm lỗi báo ra khác nhau:
  - Có từ hai khoá số nguyên mà Spark nén thành một BIGINT, khoá đứng trước có thể null và khoá đứng sau có thể báo lỗi. Khi đó Spark bỏ qua khoá sau.
- SEMI, ANTI và existence join không báo lỗi của các cặp đứng sau cặp khớp đầu tiên. Phần điều kiện mà Spark tách ra tính trước cũng được tính trước.
- Tích Descartes (`CartesianProductExec`) chạy bằng Rust và giữ thứ tự dòng của Spark. Bên phải thiếu bộ nhớ thì ghi ra đĩa. Khi bật mã hoá đĩa thì để Spark.
- `ASOF JOIN` (`SortMergeAsOfJoinExec`): INNER và LEFT OUTER, cả ba chiều. Khi Spark đọc bên phải một lượt bằng con trỏ thì engine cũng vậy, còn lại engine giữ từng nhóm bên phải, thiếu bộ nhớ thì ghi ra đĩa. Để Spark: khoá có collation, khoá lồng nhau chứa số thực, khoá có thể báo lỗi, chiều gần nhất trên kiểu khác số, DATE, TIMESTAMP, INTERVAL.
- Khoá ở mỗi bên cũng chịu giới hạn độ sâu của biểu thức ở mục 2.
- Khi một dòng khớp nhiều lần làm chuỗi bị nhân bản, batch kết quả dừng ở khoảng 64 MB chuỗi.
- Bên dựng rỗng thì INNER, SEMI và ANTI không tính khoá bên quét, giống Spark.
- Mỗi executor dựng một bảng băm cho mỗi `HashedRelation`, các task dùng chung. Riêng bên dựng rỗng thì mỗi lần chạy dựng một bảng tạm. Bảng được giải phóng khi Spark bỏ `HashedRelation` đó. Trong lúc ấy bộ nhớ giữ cả hai bản, nên bảng phát càng lớn càng cần tăng `spark.executor.memoryOverhead`.
- Chỉ số `number of build rows` đếm số dòng đã đọc để dựng bảng, bằng 0 ở các task dùng lại bảng có sẵn.

## 14. Expand và Generate

`ExpandExec` nhân mỗi dòng thành nhiều dòng cho `ROLLUP`, `CUBE`, `GROUPING SETS` và nhiều `COUNT(DISTINCT ...)`.

- Dòng ra xen kẽ đúng như Spark. Khi phía trên trong cùng đoạn là bước gộp và mỗi phép chiếu rơi vào nhóm riêng (`ROLLUP`, `CUBE`, nhiều `DISTINCT`), engine trả lần lượt từng phép chiếu cho cả batch để nhanh hơn. Cửa sổ trượt và dữ liệu streaming luôn giữ thứ tự của Spark.
- Một phép chiếu có biểu thức không hỗ trợ thì cả `ExpandExec` trả về Spark.
- Khác Spark ở một điểm: khi `LIMIT` cắt giữa các dòng sinh ra từ cùng một dòng vào, engine dừng đúng dòng cần lấy, giống Spark lúc tắt whole stage codegen. Khi bật whole stage codegen, Spark tính hết các dòng đó rồi mới dừng, nên có thể báo lỗi ở dòng không cần tới.

`GenerateExec` chạy bằng Rust với `explode`, `posexplode`, `inline`, `stack`, `json_tuple`, `unnest` một mảng và bản `outer` của chúng, cùng `ReplicateRows` mà Spark sinh ra cho `INTERSECT ALL`, `EXCEPT ALL`. `variant_explode` cũng do Rust tính, theo mục 11.8. `unnest` nhiều mảng hoặc có `WITH ORDINALITY` do JVM tính theo lô như mục 3.1. UDTF, `GAP FILL` và hàm sinh dòng khác do Spark chạy. Một mảng dài được cắt thành nhiều batch nên không giữ cả kết quả trong bộ nhớ.

## 15. Sắp xếp và LIMIT

- Khoá sắp xếp: mọi kiểu ở mục 1 trừ kiểu chứa MAP, theo đúng thứ tự của Spark (NaN lớn nhất, -0.0 bằng 0.0).
- Thứ tự các dòng trùng khoá giống Spark, kể cả khi Spark dùng radix sort và đổi chỗ các dòng null.
- Khoá thứ hai trở đi có thể báo lỗi: engine chỉ báo khi có dòng khác bằng dòng lỗi ở mọi khoá trước, như Spark. Khoá như vậy mà phải gọi JVM, không tất định hoặc thuộc `ORDER BY ... LIMIT` thì trả về Spark với mã `EXPRESSION`.
- `ORDER BY ... LIMIT` ở gốc câu truy vấn do driver của Spark trộn ở bước cuối. Nằm trong câu lớn hơn thì cả bước trộn, `OFFSET` và các biểu thức sau `LIMIT` chạy bằng Rust, trừ khi tắt shuffle dạng cột hoặc biểu thức không tất định. Cả hai trường hợp engine chỉ chọn sẵn K dòng đầu của từng partition khi mọi cột được giữ lại sau `LIMIT` đều là khoá sắp xếp và không có số thực, hoặc khi khoá sắp xếp chứa mọi khoá nhóm của bước gộp cuối bên dưới. Các trường hợp khác để nguyên, vì hai bên có thể chọn khác nhau giữa các dòng trùng khoá.
- Thiếu bộ nhớ thì các đoạn đã xếp được ghi ra file tạm rồi trộn lại.

## 16. Window

- Hàm chạy bằng Rust: `row_number`, `rank`, `dense_rank`, `percent_rank`, `cume_dist`, `ntile`, `lag`, `lead`, `nth_value`, `first_value`, `last_value`, `count`, `sum`, `avg`, `min`, `max`, `max_by`, `min_by`, `stddev`, `variance`, `skewness`, `kurtosis`, `covar_*`, `corr`, kể cả `sum` và `avg` trên INTERVAL.
- Khung `ROWS` nhận mọi biên. Khung `RANGE` có độ lệch cần một khoá sắp xếp và biên là hằng: số nguyên, DECIMAL cùng kiểu với khoá, số thực, DATE cộng số ngày hoặc INTERVAL, TIMESTAMP cộng INTERVAL.
- Để Spark chạy: biên là INTERVAL kiểu cũ, độ lệch bằng giá trị nhỏ nhất của kiểu.
- Khi bật `spark.sql.window.segmentTree.enabled`, khung không bắt đầu từ đầu partition chỉ chạy bằng Rust với `count`, `sum` số nguyên khi tắt ANSI, `min`, `max`, `bit_*`, vì các hàm này không phụ thuộc thứ tự gộp.
- Khung trượt được tính lại khi biên dưới di chuyển, như Spark mặc định. Khung lớn hơn bộ nhớ được cấp thì đọc lại từ file tạm nên rất chậm.
- Cũng chạy bằng Rust: `try_sum`, `try_avg`, `bit_and`, `bit_or`, `bit_xor`, `bool_and`, `bool_or`, `count_if`, `collect_list`, `collect_set` trên kiểu phẳng (`collect_set` trừ BINARY), và hàm gộp có `FILTER`.
- `counter_diff` một và hai đối số chạy theo luồng. `interpolate_ffill`, `interpolate_bfill` nhận mọi kiểu ở mục 1, `interpolate_linear` nhận mọi kiểu số.
- Hàm gộp khác (`percentile`, `median`, `percentile_approx`, `approx_count_distinct`, `mode`, UDAF, các sketch, `collect_set` trên STRUCT, `FILTER` trên `first_value`...) do JVM tính trên khung mà engine đã dựng. Engine vẫn lo xếp dòng, chia nhóm và các hàm còn lại. Tắt bằng `spark.sql.nativeEngine.hostExpressions.enabled=false`.
- Để Spark chạy: `DISTINCT`, hàm không tất định, hàm window không phải hàm gộp mà engine chưa có.
- `session_window`: engine cập nhật khoảng của từng phiên rồi gộp theo luồng. Khoảng cách phiên được phép thay đổi theo dòng. Khoá là số thực, `sum` hoặc `avg` trên DECIMAL quá 28 chữ số thì phần đó do Spark chạy.
- `WindowGroupLimitExec`, tức bước Spark tự thêm cho `row_number() <= K`, cũng chạy bằng Rust. Khi đứng ngay trên bước sắp xếp cùng khoá, dòng thừa bị bỏ trước khi chép các cột, nên khử trùng bằng `row_number() = 1` không phải ghi lại mọi dòng.

## 17. Shuffle dạng cột

Khi ngay dưới `ShuffleExchangeExec` là một đoạn Rust, dữ liệu được ghi và đọc theo cột thay vì từng dòng. Đặt `spark.sql.nativeEngine.shuffle.enabled` là `false` để tắt.

- Chia theo băm và gom về một partition: mỗi dòng về đúng partition mà Spark chọn, nên một bên nối chạy bằng Rust và bên kia bằng Spark vẫn khớp.
- Chia theo khoảng (`ORDER BY` toàn bảng): dòng biên lấy bằng đúng cách lấy mẫu của Spark. Khi bật `spark.rdd.rangePartitioner.legacySeedWithRddId`, hoặc khoá chứa ARRAY, thì để Spark chia.
- Chia xoay vòng (`REPARTITION(n)`): khi `spark.sql.execution.sortBeforeRepartition` bật như mặc định, engine xếp các dòng trước khi chia để chạy lại vẫn ra cách chia cũ.
- Checksum của từng partition được tính theo băm của các dòng. Giá trị khác Spark nhưng vẫn không phụ thuộc thứ tự dòng.

## 18. Ghi Parquet

Rust mã hoá nội dung file. Đường dẫn, commit, `maxRecordsPerFile` và số liệu của lệnh ghi vẫn do Spark lo. Đặt `spark.sql.nativeEngine.parquet.write.enabled` là `false` để tắt.

Rust ghi khi đủ các điều kiện sau, thiếu một thì Spark ghi:

- Định dạng Parquet. Ghi có partition hoặc có bucket cần `spark.sql.maxConcurrentOutputFileWriters` bằng 0 như mặc định.
- Cột partition kiểu BOOLEAN, số nguyên, DECIMAL, DATE, TIMESTAMP, TIMESTAMP_NTZ, STRING hoặc BINARY.
- Dữ liệu cần ghi do Rust tính ra, hoặc là dòng của Spark khi ước lượng từ 1 MB trở lên (`spark.sql.nativeEngine.parquet.write.rowSourceMinBytes`).
- Bucket chia theo cách của Spark, không phải của Hive.
- Mọi cột là kiểu ở mục 1, gồm ARRAY, MAP, STRUCT lồng nhau. Cột partition TIME thì Spark ghi.
- VARIANT chỉ do Rust ghi khi tắt `spark.sql.variant.writeShredding.enabled` và `spark.sql.parquet.variant.annotateLogicalType.enabled`.
- Nén `none`, `snappy`, `gzip` hoặc `zstd`.
- Không dùng chế độ rebase `LEGACY`, tắt thống kê cột, `parquet.writer.version` khác v1, mã hoá Parquet.
- Cấu hình riêng từng cột chỉ gồm `parquet.enable.dictionary#cột` và `parquet.bloom.filter.{enabled,expected.ndv,fpp}#cột`. `parquet.bloom.filter.max.bytes` phải là luỹ thừa của 2.

Khác với file do Spark ghi:

- Row group đo theo số byte chưa nén nên thường nhỏ hơn với cùng `parquet.block.size`.
- Thống kê của FLOAT, DOUBLE dùng thứ tự mặc định của Parquet, không phải thứ tự IEEE 754 mà parquet-java 1.18 ghi.
- Khúc cột FLOAT, DOUBLE có NaN và cột TIMESTAMP ghi kiểu INT96 không có thống kê, kể cả số null. Vì vậy `spark.sql.parquet.aggregatePushdown` (mặc định tắt) báo thiếu thống kê khi đếm cột đó.
- `created_by` trong footer ghi tên thư viện Rust.
- Khúc cột FLOAT, DOUBLE có NaN không kèm bloom filter. Khúc còn nguyên mã hoá từ điển cũng không kèm, như Spark.
- Cột nằm trong ARRAY, MAP chỉ có thống kê của cả khúc cột, không có chỉ mục trang.

### 18.1. Ghi TEXT, CSV, JSON

Đặt `spark.sql.nativeEngine.text.write.enabled` là `false` để tắt. Nội dung file giống Spark từng byte, dữ liệu nén do codec của Hadoop nén như Spark.

- TEXT: một cột STRING, mọi `lineSep`.
- CSV: BOOLEAN, số, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ, TIME, INTERVAL ANSI, kể cả bảng một cột. Nhận các tuỳ chọn `header`, `sep`, `quote`, `escape`, `charToEscapeQuoteEscaping`, `comment`, `quoteAll`, `escapeQuotes`, `nullValue`, `emptyValue`, `treatNullAsEmptyString`, `ignoreLeadingWhiteSpace`, `ignoreTrailingWhiteSpace`, `lineSep`, `dateFormat`, `timestampFormat`, `timestampNTZFormat`, `timeZone`.
- CSV do Spark ghi khi: `locale` khác `en-US`, `timeFormat` khác mặc định, ký tự của `quote`, `escape`, `comment`, `lineSep` ngoài ASCII, mẫu ngày giờ có trường mà `date_format` ở mục 11.3 không nhận (riêng `XXX`, `XXXXX` ở cuối mẫu TIMESTAMP thì nhận).
- JSON: các kiểu mà `to_json` nhận. Tuỳ chọn `ignoreNullFields`, `timeZone`, `lineSep`, `sortKeys`, `writeNonAsciiCharacterAsCodePoint`, `dateFormat`, `timestampFormat`, `timestampNTZFormat` với mẫu mà `to_json` nhận. Có `pretty` hoặc mẫu khác thì Spark ghi.
- `encoding` khác UTF-8, `timeParserPolicy` là `LEGACY` (trừ TEXT) thì Spark ghi.
- File nén snappy, lz4 có thể chia khối khác Spark, nội dung giải nén vẫn giống.

### 18.2. Ghi ORC

Đặt `spark.sql.nativeEngine.orc.write.enabled` là `false` để tắt. Điều kiện về partition, bucket và nguồn dữ liệu như ở mục 18.

- Kiểu: BOOLEAN, số nguyên, FLOAT, DOUBLE, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ, TIME, INTERVAL ANSI, ARRAY, MAP, STRUCT.
- Nén `none`, `zlib`, `snappy`, `lz4`, `zstd`. Các khoá `orc.compress`, `orc.stripe.size`, `orc.compress.size`, `orc.row.index.stride` được dùng như Spark. Đặt khoá `orc.*` khác thì Spark ghi, trừ `orc.dictionary.key.threshold` bằng 0.8 như mặc định.
- Spark ghi khi có: timestamp nano, VARIANT, INTERVAL lịch, VOID, CHAR, VARCHAR, STRUCT rỗng, cột partition kiểu số thực hoặc TIME.
- Ngày giờ trước 15/10/1582 được đổi sang lịch cũ bằng đúng bảng của Spark, footer ghi loại lịch như Spark.

Khác với file do Spark ghi, còn dữ liệu đọc ra thì giống:

- Ranh giới stripe tính theo số byte chưa nén, nên số stripe và kích thước file khác.
- Quyết định dùng từ điển cho từng stripe, và cách cắt các đoạn RLE có thể khác.
- Không ghi bloom filter và phiên bản phần mềm. Tổng của cột DOUBLE trong thống kê có thể lệch bit cuối.

### 18.3. Ghi Avro

Đặt `spark.sql.nativeEngine.avro.write.enabled` là `false` để tắt. Điều kiện về partition, bucket và nguồn dữ liệu như ở mục 18.

- Kiểu: BOOLEAN, số, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ, TIME, INTERVAL ANSI, ARRAY, MAP khoá STRING, STRUCT.
- Nén `uncompressed`, `snappy`, `deflate`, `zstandard`. Nhận `recordName`, `recordNamespace`, `maxRecordsPerFile`, `avro.mapred.sync.interval`.
- Spark ghi khi có: `avroSchema`, `avroSchemaUrl`, rebase `LEGACY`, nén `bzip2`, `xz`, VARIANT, INTERVAL lịch, timestamp nano, VOID, CHAR, VARCHAR, STRUCT rỗng.
- File không nén giống Spark từng byte, trừ marker đồng bộ ngẫu nhiên. File nén có thể khác byte, dữ liệu giải nén giống.
- MAP có quá nhiều khoá trùng mã băm thì engine báo lỗi, hãy tắt cấu hình trên.

## 19. Streaming

Rust chỉ chạy phần không giữ trạng thái của truy vấn structured streaming:

- `Project`, `Filter`, `Expand`, `Generate`, broadcast join với bảng tĩnh ở bên phải, đọc file khi không có bộ lọc đẩy xuống.
- Shuffle theo khoá băm, khi khoá không phải số thực và không có collation. Số partition và cách chia giống Spark nên checkpoint dùng chung được khi bật hay tắt engine.
- `HashAggregate` với `count`, `sum`, `avg`, `min`, `max`, `bit_and`, `bit_or`, `bit_xor` trên số, ngày giờ và BOOLEAN.

Các toán tử đọc ghi trạng thái, watermark, khử trùng, nối hai luồng và ghi kết quả vẫn của Spark. Câu có `LIMIT` trên luồng, chế độ continuous và real-time do Spark chạy trọn, vì engine đọc trước cả batch.
