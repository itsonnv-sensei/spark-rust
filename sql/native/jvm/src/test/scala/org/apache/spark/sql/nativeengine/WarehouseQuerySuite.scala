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

package org.apache.spark.sql.nativeengine

import java.io.File
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkConf
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.util.Utils

/** Các câu truy vấn kiểu model kho dữ liệu, trộn nhiều hàm và toán tử trong một câu dài. */
class WarehouseQuerySuite extends ParquetTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "Asia/Ho_Chi_Minh")
    .set(SQLConf.LEGACY_TIME_PARSER_POLICY.key, "CORRECTED")
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key, "10485760")

  private var base: File = _

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"

  private val modes = Seq(Seq(ansi), Seq(legacy), Seq(ansi, smallBatch))

  // Dữ liệu

  private val eventColumns = Seq(
    "id as event_id",
    "id div 2 as order_no",
    """case when id % 97 = 0 then null
      |     when id % 13 = 0
      |       then concat('  KH-', lpad(cast(pmod(hash(id, 5), 220) as string), 4, '0'), ' ')
      |     else concat('KH-', lpad(cast(pmod(hash(id, 5), 220) as string), 4, '0'))
      |end as customer_code""".stripMargin,
    "case when id % 89 != 0 then pmod(hash(id, 1), 12) end as store_id",
    "concat('SP-', lpad(cast(id % 53 as string), 3, '0')) as sku",
    """cast(case when id % 61 = 0 then null
      |          when id % 43 = 0 then 0
      |          when id % 29 = 0 then -pmod(hash(id, 2), 900000) / 100
      |          else pmod(hash(id, 2), 9000000) / 100
      |     end as decimal(18,2)) as amount""".stripMargin,
    """case when id % 61 = 0 then null
      |     when id % 47 = 0 then 'N/A'
      |     when id % 41 = 0 then ''
      |     else concat(format_number(pmod(hash(id, 2), 9000000) / 100, 2), ' đ')
      |end as amount_text""".stripMargin,
    """case when id % 71 = 0 then ''
      |     when id % 83 = 0 then 'abc'
      |     when id % 67 = 0 then null
      |     when id % 31 = 0 then ' 3 '
      |     else cast(pmod(hash(id, 3), 9) + 1 as string)
      |end as qty_text""".stripMargin,
    """element_at(array('paid', 'PAID ', ' Refund', 'cancelled', '', 'Đã huỷ', 'chờ xử lý',
      |    cast(null as string)), pmod(hash(id, 6), 8) + 1) as status""".stripMargin,
    """concat('Ghi chú: khách đặt hàng, sđt 09',
      |    lpad(cast(pmod(hash(id, 7), 100000000) as string), 8, '0'),
      |    case when id % 3 = 0 then concat(', email kh', cast(id as string), '@congty.vn')
      |         else '' end) as note""".stripMargin,
    // Một nửa số dòng nằm sát nửa đêm, khoảng 600 ngày có ngày 29 tháng 2
    """timestamp_micros(unix_micros(timestamp'2023-11-01 00:00:00') + (id % 600) * 86400000000
      |    + case id % 4 when 0 then 0 when 1 then 86399999999 when 2 then 1000000
      |      else pmod(hash(id, 4), 86400) * 1000000L end) as event_ts""".stripMargin)

  private val customerColumns = Seq(
    "concat('KH-', lpad(cast(id as string), 4, '0')) as customer_code",
    """concat(element_at(array('Nguyễn', 'Trần', 'Lê', 'Phạm'), cast(id % 4 as int) + 1), ' ',
      |    element_at(array('văn an', 'thị bình', 'đức cường'), cast(id % 3 as int) + 1))
      |    as full_name""".stripMargin,
    """element_at(array('vàng', 'bạc', 'đồng', cast(null as string)),
      |    cast(id % 4 as int) + 1) as tier""".stripMargin,
    "date_add(date'2020-02-29', cast(id * 7 as int)) as joined_date",
    "date_format(date_add(date'2020-02-29', cast(id * 7 as int)), 'yyyyMMdd') as joined_text")

  private val storeColumns = Seq(
    "cast(id as int) as store_id",
    """element_at(array('Hà Nội', 'TP Hồ Chí Minh', 'Đà Nẵng', 'Cần Thơ', 'Huế'),
      |    cast(id % 5 as int) + 1) as city""".stripMargin,
    "case when id % 2 = 0 then 'Bắc' else 'Nam' end as region")

  private val productColumns = Seq(
    "concat('SP-', lpad(cast(id as string), 3, '0')) as sku",
    """element_at(array('đồ uống', 'thực phẩm', 'gia dụng', 'điện tử'),
      |    cast(id % 4 as int) + 1) as category""".stripMargin,
    "cast(case when id % 11 = 0 then 0 else id * 1234.5 end as decimal(18,2)) as cost")

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()
    register("events", 5000, 3, eventColumns)
    register("customers", 200, 1, customerColumns)
    register("stores", 10, 1, storeColumns)
    register("products", 50, 1, productColumns)
  }

  override def afterAll(): Unit = {
    try {
      Seq("events", "customers", "stores", "products").foreach(spark.catalog.dropTempView)
      Utils.deleteRecursively(base)
    } finally {
      super.afterAll()
    }
  }

  private def register(name: String, rows: Int, files: Int, columns: Seq[String]): Unit = {
    val dir = new File(base, name)
    writeParquet(spark.range(0, rows, 1, files).selectExpr(columns: _*), dir)
    spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView(name)
  }

  // Lớp staging dùng chung, viết bằng CTE để mỗi chế độ ANSI được phân tích lại

  private val Staging =
    """with stg as (
      |  select event_id
      |    , order_no
      |    , nullif(trim(customer_code), '') as customer_code
      |    , coalesce(store_id, -1) as store_id
      |    , sku
      |    , coalesce(amount, cast(0 as decimal(18,2))) as amount
      |    , try_cast(nullif(trim(qty_text), '') as int) as qty
      |    , case lower(trim(status))
      |        when 'paid' then 'paid'
      |        when 'refund' then 'refund'
      |        when 'cancelled' then 'cancelled'
      |        when 'đã huỷ' then 'cancelled'
      |        when '' then 'unknown'
      |        else coalesce(lower(trim(status)), 'unknown')
      |      end as status
      |    , event_ts
      |    , cast(event_ts as date) as event_date
      |  from events
      |)
      |""".stripMargin

  /** Câu truy vấn phải trả ít nhất một dòng, mọi Project và Filter chạy bằng Rust. */
  private def checkModel(query: String): Unit = modes.foreach { confs =>
    checkRows(query, confs)
    checkNative(query, confs: _*)
  }

  /** Như [[checkModel]], nhưng có hàm cố ý chưa hỗ trợ nên một phần chạy bằng Spark. */
  private def checkMixedModel(query: String): Unit = modes.foreach { confs =>
    checkRows(query, confs)
    checkPartlyNative(query, FallbackReason.EXPRESSION, confs: _*)
  }

  private def checkRows(query: String, confs: Seq[(String, String)]): Unit =
    withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      assert(!spark.sql(query).isEmpty, s"Câu truy vấn không trả dòng nào: $query")
    }

  // Lớp staging

  test("staging: đổi chuỗi số tiền và số lượng sang kiểu số") {
    checkModel(
      """select event_id
        |  , try_cast(regexp_replace(amount_text, '[^0-9.-]', '') as decimal(18,2)) as amount
        |  , try_cast(nullif(trim(qty_text), '') as int) as qty
        |  , coalesce(try_cast(qty_text as bigint), 0L) * 10 as qty_ten
        |  , case when amount_text is null then 'thiếu'
        |         when amount_text in ('', 'N/A') then 'sai định dạng'
        |         when amount < 0 then 'âm'
        |         when amount = 0 then 'bằng không'
        |         else 'hợp lệ' end as quality
        |from events
        |where coalesce(amount_text, 'x') != 'bỏ'""".stripMargin)
  }

  test("staging: đọc ngày giờ từ chuỗi có định dạng") {
    checkModel(
      """with raw as (
        |  select event_id
        |    , case when event_id % 19 = 0 then 'không rõ'
        |           when event_id % 23 = 0 then ''
        |           when event_id % 37 = 0 then '2023-02-29 10:00:00'
        |           else date_format(event_ts, 'yyyy-MM-dd HH:mm:ss') end as created_at
        |  from events
        |)
        |select event_id
        |  , created_at
        |  , try_to_timestamp(created_at, 'yyyy-MM-dd HH:mm:ss') as created_ts
        |  , try_cast(created_at as date) as created_date
        |  , try_cast(created_at as timestamp) as created_cast
        |  , unix_timestamp(try_to_timestamp(created_at, 'yyyy-MM-dd HH:mm:ss')) as epoch
        |from raw""".stripMargin)
  }

  test("staging: ngày tham gia của khách theo nhiều hàm ngày") {
    checkModel(
      """select customer_code
        |  , to_date(joined_text, 'yyyyMMdd') as joined
        |  , add_months(joined_date, 12) as first_year
        |  , last_day(joined_date) as month_end
        |  , datediff(date'2025-06-30', joined_date) as age_days
        |  , months_between(date'2025-06-30', joined_date) as age_months
        |  , trunc(joined_date, 'MM') as joined_month
        |  , next_day(joined_date, 'Mon') as next_monday
        |  , concat(year(joined_date), '-Q', quarter(joined_date)) as joined_quarter
        |from customers
        |where to_date(joined_text, 'yyyyMMdd') = joined_date""".stripMargin)
  }

  test("staging: tách mã, số điện thoại và thư điện tử bằng regexp") {
    checkModel(
      """select event_id
        |  , split_part(trim(customer_code), '-', 2) as customer_no
        |  , try_cast(split_part(sku, '-', 2) as int) as product_no
        |  , regexp_extract(note, '(09[0-9]{8})', 1) as phone
        |  , regexp_replace(note, '09[0-9]{8}', '09********') as masked
        |  , regexp_replace(note, '([a-z0-9]+)@([a-z]+)[.]vn', '***@$2.vn') as masked_mail
        |  , regexp_extract(trim(customer_code), '^([A-Z]{2})-([0-9]+)$', 2) as code_digits
        |from events
        |where note rlike 'sđt 09[0-9]{8}'""".stripMargin)
  }

  test("staging: chuẩn hoá chuỗi tiếng Việt") {
    checkModel(
      """select customer_code
        |  , upper(full_name) as upper_name
        |  , lower(upper(full_name)) as lower_name
        |  , substring(full_name, 1, instr(full_name, ' ') - 1) as family_name
        |  , length(full_name) as chars
        |  , octet_length(full_name) as bytes
        |  , translate(full_name, 'ăâđêôơư', 'aadeoou') as ascii_name
        |  , lpad(split_part(customer_code, '-', 2), 8, '0') as padded
        |  , concat_ws(' | ', full_name, tier, cast(joined_date as string)) as label
        |  , coalesce(tier, 'chưa xếp hạng') as tier_name
        |from customers
        |where full_name like 'Nguyễn%' or full_name like '%bình' or tier is null""".stripMargin)
  }

  test("staging: khoá thay thế bằng md5, sha2 và hàm băm") {
    checkModel(Staging +
      """select md5(concat_ws('|', cast(order_no as string), coalesce(customer_code, '_'),
        |    cast(event_date as string))) as order_key
        |  , sha2(concat_ws('|', sku, cast(amount as string), cast(event_ts as string)), 256)
        |    as line_key
        |  , sha1(sku) as sku_key
        |  , crc32(status) as status_crc
        |  , hash(customer_code, store_id, amount) as bucket
        |  , xxhash64(event_id, event_date, event_ts) as row_hash
        |from stg""".stripMargin)
  }

  test("staging: hàm chỉ Spark tính được nên quay về Spark một phần") {
    registerSparkOnly()
    checkMixedModel(Staging +
      """, named as (
        |  select c.customer_code, spark_only(c.full_name) as display_name from customers c
        |)
        |select s.event_id, n.display_name, s.amount * 2 as doubled
        |from stg s
        |join named n on s.customer_code = n.customer_code
        |where s.status = 'paid'""".stripMargin)
  }

  // Lớp trung gian

  test("trung gian: nối sự kiện với ba bảng chiều qua nhiều CTE") {
    checkModel(Staging +
      """, paid as (
        |  select * from stg where status = 'paid' and qty is not null
        |), enriched as (
        |  select p.event_id, p.event_date, p.amount, p.qty
        |    , c.full_name, coalesce(c.tier, 'khác') as tier
        |    , s.city, s.region, d.category, d.cost
        |  from paid p
        |  join customers c on p.customer_code = c.customer_code
        |  join stores s on p.store_id = s.store_id
        |  join products d on p.sku = d.sku
        |), priced as (
        |  select *, amount - cost * qty as margin from enriched
        |)
        |select *
        |  , case when margin > 0 then 'lãi' when margin < 0 then 'lỗ' else 'hoà' end as result
        |  , round(margin / nullif(amount, 0), 4) as margin_rate
        |from priced""".stripMargin)
  }

  test("trung gian: left join rồi lọc dòng không khớp") {
    checkModel(Staging +
      """select s.event_id, s.customer_code, s.store_id, s.amount
        |  , coalesce(c.full_name, 'khách lạ') as name
        |from stg s
        |left join customers c on s.customer_code = c.customer_code
        |left join stores t on s.store_id = t.store_id and t.region = 'Bắc'
        |where c.customer_code is null and t.store_id is null""".stripMargin)
  }

  test("trung gian: anti join và semi join") {
    checkModel(Staging +
      """, vip as (
        |  select customer_code from customers where tier = 'vàng'
        |), unknown_product as (
        |  select s.* from stg s left anti join products d on s.sku = d.sku
        |)
        |select u.event_id, u.sku, u.amount + 1 as amount_next
        |from unknown_product u
        |left semi join vip v on u.customer_code = v.customer_code""".stripMargin)
  }

  test("trung gian: exists và not exists") {
    checkModel(Staging +
      """select s.event_id, upper(s.status) as status, abs(s.amount) as size
        |from stg s
        |where exists (select 1 from customers c
        |    where c.customer_code = s.customer_code and c.joined_date < s.event_date)
        |  and not exists (select 1 from stores t
        |    where t.store_id = s.store_id and t.city = 'Huế')""".stripMargin)
  }

  test("trung gian: union all doanh thu và hoàn tiền") {
    checkModel(Staging +
      """, sales as (
        |  select event_id, event_date, store_id, amount, 'bán' as kind
        |  from stg where status = 'paid'
        |), refunds as (
        |  select event_id, event_date, store_id, -abs(amount) as amount, 'hoàn' as kind
        |  from stg where status = 'refund'
        |), ledger as (
        |  select * from sales union all select * from refunds
        |)
        |select l.*, t.city
        |  , concat(cast(year(event_date) as string), '-',
        |      lpad(cast(month(event_date) as string), 2, '0')) as period
        |from ledger l
        |left join stores t on l.store_id = t.store_id
        |where l.amount != 0""".stripMargin)
  }

  test("trung gian: khử trùng đơn hàng bằng row_number") {
    checkModel(Staging +
      """, ranked as (
        |  select *, row_number() over (
        |      partition by order_no order by event_ts desc, event_id desc) as rn
        |  from stg
        |)
        |select order_no, event_id, customer_code, status, amount
        |  , date_add(event_date, 30) as due_date
        |  , hour(event_ts) * 60 + minute(event_ts) as minute_of_day
        |from ranked
        |where rn = 1 and status != 'cancelled'""".stripMargin)
  }

  test("trung gian: thời điểm quanh nửa đêm và ngày nhuận") {
    checkModel(Staging +
      """select event_id, event_ts, event_date
        |  , cast(event_ts as string) as ts_text
        |  , date_format(event_ts, 'dd/MM/yyyy HH:mm') as shown
        |  , date_trunc('HOUR', event_ts) as hour_start
        |  , date_trunc('WEEK', event_ts) as week_start
        |  , dayofweek(event_date) as dow
        |  , dayofyear(event_date) as doy
        |  , weekofyear(event_date) as week
        |  , unix_micros(event_ts) as micros
        |  , timestampadd(SECOND, 1, event_ts) as next_second
        |  , timestampdiff(DAY, timestamp'2024-02-29 00:00:00', event_ts) as since_leap
        |from stg
        |where hour(event_ts) in (0, 23)
        |  or (month(event_date) = 2 and day(event_date) = 29)""".stripMargin)
  }

  test("trung gian: tổng hợp theo khách rồi nối ngược lại") {
    checkModel(Staging +
      """, per_customer as (
        |  select customer_code, sum(amount) as total, count(*) as orders
        |    , max(event_ts) as last_seen
        |  from stg where customer_code is not null
        |  group by customer_code
        |), segmented as (
        |  select c.customer_code, c.full_name, p.total, p.orders, p.last_seen
        |    , case when p.total is null then 'chưa mua'
        |           when p.total >= 500000 then 'lớn'
        |           when p.total >= 100000 then 'vừa'
        |           else 'nhỏ' end as segment
        |  from customers c
        |  left join per_customer p on c.customer_code = p.customer_code
        |)
        |select *
        |  , round(total / nullif(orders, 0), 2) as ticket
        |  , datediff(date'2025-06-30', cast(last_seen as date)) as recency
        |from segmented""".stripMargin)
  }

  // Lớp mart

  test("mart: gộp nhiều khoá với sum có case và HAVING") {
    checkModel(Staging +
      """select t.region, t.city, d.category
        |  , count(*) as events
        |  , count(s.qty) as with_qty
        |  , sum(case when s.status = 'paid' then s.amount else 0 end) as paid
        |  , sum(case when s.status = 'refund' then abs(s.amount) else 0 end) as refunded
        |  , sum(if(s.status = 'cancelled', 1, 0)) as cancelled
        |  , avg(s.amount) as average
        |  , min(s.event_ts) as first_ts
        |  , max(s.event_date) as last_date
        |from stg s
        |join stores t on s.store_id = t.store_id
        |join products d on s.sku = d.sku
        |group by t.region, t.city, d.category
        |having count(*) > 3 and sum(s.amount) > 0""".stripMargin)
  }

  test("mart: đếm khách và sản phẩm khác nhau") {
    checkModel(Staging +
      """select status, store_id
        |  , count(distinct customer_code) as customers
        |  , count(distinct sku) as products
        |  , count(distinct event_date) as days
        |  , sum(amount) as total
        |  , count(*) as events
        |from stg
        |where amount >= 0
        |group by status, store_id""".stripMargin)
  }

  test("mart: tỉ lệ bằng phép chia DECIMAL") {
    checkModel(Staging +
      """, totals as (
        |  select store_id
        |    , sum(amount) as total
        |    , sum(case when status = 'paid' then amount else 0 end) as paid
        |    , sum(case when status = 'refund' then amount else 0 end) as refunded
        |    , count(*) as events
        |  from stg group by store_id
        |)
        |select store_id, total
        |  , paid / nullif(total, 0) as paid_ratio
        |  , round(refunded * 100 / nullif(paid, 0), 4) as refund_percent
        |  , cast(total / events as decimal(20,4)) as per_event
        |  , greatest(paid, refunded) as bigger
        |  , least(paid, refunded) as smaller
        |  , floor(total) as total_floor
        |  , ceil(total / 1000) as thousands
        |from totals
        |where total != 0""".stripMargin)
  }

  test("mart: rollup theo vùng và thành phố") {
    checkModel(Staging +
      """select t.region, t.city
        |  , grouping(t.region) as all_regions
        |  , grouping(t.city) as all_cities
        |  , sum(s.amount) as total
        |  , count(*) as events
        |from stg s
        |join stores t on s.store_id = t.store_id
        |where s.status in ('paid', 'refund')
        |group by rollup(t.region, t.city)""".stripMargin)
  }

  test("mart: grouping sets theo nhóm hàng, trạng thái và tháng") {
    checkModel(Staging +
      """select d.category, s.status
        |  , trunc(s.event_date, 'MM') as month_start
        |  , grouping_id() as level
        |  , sum(s.amount) as total
        |  , sum(s.qty) as quantity
        |from stg s
        |join products d on s.sku = d.sku
        |group by grouping sets (
        |  (d.category, s.status), (trunc(s.event_date, 'MM')), (s.status), ())""".stripMargin)
  }

  test("mart: doanh thu tháng và so kỳ trước bằng lag") {
    checkModel(Staging +
      """, monthly as (
        |  select cast(date_trunc('MONTH', event_ts) as date) as month_start
        |    , store_id
        |    , sum(amount) as total
        |  from stg where status = 'paid'
        |  group by 1, 2
        |), compared as (
        |  select *, lag(total) over (partition by store_id order by month_start) as previous
        |  from monthly
        |)
        |select month_start, store_id, total, previous
        |  , total - previous as delta
        |  , round((total - previous) / nullif(previous, 0), 4) as growth
        |  , case when previous is null then 'mới'
        |         when total > previous then 'tăng'
        |         else 'giảm' end as trend
        |from compared
        |where coalesce(total, 0) != 0""".stripMargin)
  }

  test("mart: xếp hạng sản phẩm và tỉ trọng trong nhóm hàng") {
    checkModel(Staging +
      """, sold as (
        |  select d.category, s.sku, sum(s.amount) as total, sum(coalesce(s.qty, 0)) as quantity
        |  from stg s join products d on s.sku = d.sku
        |  group by d.category, s.sku
        |), ranked as (
        |  select *
        |    , rank() over (partition by category order by total desc, sku) as position
        |    , sum(total) over (partition by category) as category_total
        |  from sold
        |)
        |select category, sku, total, quantity, position
        |  , round(total / nullif(category_total, 0), 6) as share
        |from ranked
        |where position <= 5""".stripMargin)
  }

  test("mart: khách quay lại theo tháng đầu tiên") {
    checkModel(Staging +
      """, first_order as (
        |  select customer_code, trunc(min(event_date), 'MM') as cohort
        |  from stg where customer_code is not null
        |  group by customer_code
        |), activity as (
        |  select f.cohort, s.customer_code
        |    , cast(months_between(trunc(s.event_date, 'MM'), f.cohort) as int) as month_no
        |  from stg s join first_order f on s.customer_code = f.customer_code
        |)
        |select cohort, month_no
        |  , count(distinct customer_code) as active
        |  , count(*) as events
        |from activity
        |where month_no between 0 and 6
        |group by cohort, month_no""".stripMargin)
  }

  test("mart: tổng toàn bảng không có khoá nhóm") {
    checkModel(Staging +
      """select count(*) as events
        |  , sum(amount) as total
        |  , avg(amount) as average
        |  , sum(case when status = 'paid' then 1 else 0 end) as paid_events
        |  , min(amount) as lowest
        |  , max(amount) as highest
        |  , count(distinct customer_code) as customers
        |from stg
        |where event_date >= date'2024-01-01' and event_date < date'2025-01-01'""".stripMargin)
  }

  // Ghi kết quả

  private val fact = Staging +
    """select s.event_id, s.customer_code, t.city, s.amount, s.status
      |  , md5(concat_ws('|', cast(s.order_no as string), s.sku)) as line_key
      |  , date_format(s.event_ts, 'yyyy-MM') as period
      |from stg s
      |left join stores t on s.store_id = t.store_id
      |""".stripMargin

  private def tableRows(table: String): Seq[String] =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.table(table).collect().map(_.toString).sorted.toSeq
    }

  /** Chạy lệnh ghi bằng engine hoặc Spark, trả về số đoạn Rust của mọi kế hoạch đã chạy. */
  private def write(statement: String, engine: Boolean): Int = {
    val plans = new ConcurrentLinkedQueue[SparkPlan]()
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
        plans.add(qe.executedPlan)
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = {}
    }
    spark.sparkContext.listenerBus.waitUntilEmpty()
    spark.listenerManager.register(listener)
    try {
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        spark.sql(statement)
      }
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.listenerManager.unregister(listener)
    }
    plans.asScala.toSeq.map(nativePlans(_).size).sum
  }

  Seq("true", "false").foreach { mode =>
    test(s"ghi: create table as select vào bảng phân vùng, ansi $mode") {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> mode) {
        withTable("fact_spark", "fact_native") {
          def ctas(table: String): String =
            s"create table $table using parquet partitioned by (period) as\n$fact"
          write(ctas("fact_spark"), engine = false)
          assert(write(ctas("fact_native"), engine = true) > 0, "lệnh ghi không qua Rust")
          val expected = tableRows("fact_spark")
          assert(expected.nonEmpty)
          assert(tableRows("fact_native") == expected)
          checkModel(
            """select period, city, sum(amount) as total, count(distinct line_key) as lines
              |from fact_native
              |where period >= '2024-02' and status = 'paid'
              |group by period, city""".stripMargin)
        }
      }
    }

    test(s"ghi: insert overwrite từng phân vùng, ansi $mode") {
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> mode,
          SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
        withTable("mart_spark", "mart_native") {
          def run(table: String, engine: Boolean): Int = {
            write(s"""create table $table (city string, total decimal(28,2), events bigint,
              period string) using parquet partitioned by (period)""", engine)
            def insert(condition: String): Int = write(
              s"insert overwrite table $table\n" +
                "select city, sum(amount), count(*), period\n" +
                s"from ($fact) f where $condition group by city, period", engine)
            // Lượt hai ghi đè các phân vùng năm 2024 và giữ các phân vùng khác
            insert("status = 'paid'") + insert("period like '2024%'")
          }
          run("mart_spark", engine = false)
          assert(run("mart_native", engine = true) > 0, "lệnh ghi không qua Rust")
          val expected = tableRows("mart_spark")
          assert(expected.nonEmpty)
          assert(tableRows("mart_native") == expected)
        }
      }
    }
  }
}
