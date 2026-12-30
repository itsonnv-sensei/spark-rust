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
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** 22 câu TPC-H trên dữ liệu nhỏ sinh cố định, đọc từ Parquet. */
class TpchSuite extends ParquetTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key, "10485760")

  private var base: File = _

  private val configurations: Seq[(String, Seq[(String, String)])] = Seq(
    "mặc định" -> Nil,
    "tắt whole stage codegen" -> Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
    "tắt AQE" -> Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"),
    "batch nhỏ" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "7",
      SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"))

  // Dữ liệu

  /** Số trong khoảng 0 đến n - 1, cố định theo khoá và hạt giống. */
  private def hashed(key: String, seed: Int, n: Int): String = s"pmod(hash($key, $seed), $n)"

  private def pick(values: Seq[String], index: String): String =
    s"element_at(array(${values.map(v => s"'$v'").mkString(", ")}), cast($index as int) + 1)"

  private def pickHashed(values: Seq[String], key: String, seed: Int): String =
    pick(values, hashed(key, seed, values.length))

  /** Đổi số xu sang DECIMAL(12,2). */
  private def money(cents: String): String =
    s"cast(cast($cents as decimal(18,0)) * 0.01 as decimal(12,2))"

  private def nullEvery(n: Int, value: String): String = s"if(id % $n = 0, null, $value)"

  // Đơn có khoá chia 100 dư 11 đặt cố định trong năm 1995 cho q7
  private def orderDate(key: String): String =
    s"if(pmod($key, 100) = 11, date'1995-06-01', " +
      s"date_add(date'1992-01-01', ${hashed(key, 5, 2406)}))"

  private val regions = Seq("AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST")

  private val nations = Seq(
    "ALGERIA" -> 0, "ARGENTINA" -> 1, "BRAZIL" -> 1, "CANADA" -> 1, "EGYPT" -> 4,
    "ETHIOPIA" -> 0, "FRANCE" -> 3, "GERMANY" -> 3, "INDIA" -> 2, "INDONESIA" -> 2,
    "IRAN" -> 4, "IRAQ" -> 4, "JAPAN" -> 2, "JORDAN" -> 4, "KENYA" -> 0,
    "MOROCCO" -> 0, "MOZAMBIQUE" -> 0, "PERU" -> 1, "CHINA" -> 2, "ROMANIA" -> 3,
    "SAUDI ARABIA" -> 4, "VIETNAM" -> 2, "RUSSIA" -> 3, "UNITED KINGDOM" -> 3,
    "UNITED STATES" -> 1)

  private def region: String =
    s"""select id as r_regionkey, ${pick(regions, "id")} as r_name,
       |  concat('vùng ', cast(id as string)) as r_comment
       |from range(0, 5, 1, 2)""".stripMargin

  private def nation: String = {
    val regionKeys = nations.map(_._2).mkString(", ")
    s"""select id as n_nationkey, ${pick(nations.map(_._1), "id")} as n_name,
       |  cast(element_at(array($regionKeys), cast(id as int) + 1) as bigint) as n_regionkey,
       |  ${nullEvery(7, "concat('nước ', cast(id as string))")} as n_comment
       |from range(0, 25, 1, 2)""".stripMargin
  }

  // Mỗi nước có 2 nhà cung cấp, một số bị khiếu nại cho q16
  private def supplier: String =
    s"""select id + 1 as s_suppkey,
       |  concat('Supplier#', lpad(cast(id + 1 as string), 9, '0')) as s_name,
       |  concat('địa chỉ ', cast(id as string)) as s_address,
       |  id % 25 as s_nationkey,
       |  concat(cast(id % 25 + 10 as string), '-555-', cast(1000 + id as string)) as s_phone,
       |  ${money(s"${hashed("id", 21, 1000000)} - 90000")} as s_acctbal,
       |  if(id % 17 = 3, 'sly Customer slow Complaints', ${nullEvery(11, "'ổn'")}) as s_comment
       |from range(0, 50, 1, 2)""".stripMargin

  // Khách có khoá chia hết cho 3 không có đơn và có số dư cao nhất, cho q22
  private def customer: String = {
    val segments = Seq("AUTOMOBILE", "BUILDING", "FURNITURE", "MACHINERY", "HOUSEHOLD")
    val balance = s"if(id % 3 = 2, 800000 + ${hashed("id", 31, 100000)}, " +
      s"${hashed("id", 32, 600000)} - 99999)"
    s"""select id + 1 as c_custkey,
       |  concat('Customer#', lpad(cast(id + 1 as string), 9, '0')) as c_name,
       |  ${nullEvery(13, "concat('phố ', cast(id as string))")} as c_address,
       |  id % 25 as c_nationkey,
       |  concat(cast(id % 25 + 10 as string), '-555-', cast(1000 + id as string)) as c_phone,
       |  ${money(balance)} as c_acctbal,
       |  ${pickHashed(segments, "id", 33)} as c_mktsegment,
       |  ${nullEvery(19, "concat('khách ', cast(id as string))")} as c_comment
       |from range(0, 150, 1, 2)""".stripMargin
  }

  // Năm nhóm đầu theo id chia 20 được đặt cố định cho q17, q19, q2 và q8
  private def part: String = {
    val colors = Seq("almond", "antique", "aquamarine", "azure", "beige", "forest", "green",
      "blue", "coral", "cyan")
    val type1 = pickHashed(Seq("STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"),
      "id", 41)
    val type2 = pickHashed(Seq("ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED"),
      "id", 42)
    val type3 = pickHashed(Seq("TIN", "NICKEL", "BRASS", "STEEL", "COPPER"), "id", 43)
    val size = pickHashed(Seq("SM", "MED", "LG", "JUMBO", "WRAP"), "id", 44)
    val box = pickHashed(
      Seq("CASE", "BOX", "BAG", "JAR", "PKG", "PACK", "CAN", "DRUM"), "id", 45)
    s"""select id + 1 as p_partkey,
       |  concat(${pick(colors, "id % 10")}, ' ', ${pick(colors, "id div 10 % 10")}) as p_name,
       |  concat('Manufacturer#', cast(id % 5 + 1 as string)) as p_mfgr,
       |  case id % 20 when 0 then 'Brand#23' when 1 then 'Brand#12' when 2 then 'Brand#34'
       |    else concat('Brand#', cast(${hashed("id", 46, 5)} + 1 as string),
       |      cast(${hashed("id", 47, 5)} + 1 as string)) end as p_brand,
       |  case id % 20 when 3 then concat($type1, ' ', $type2, ' BRASS')
       |    when 4 then 'ECONOMY ANODIZED STEEL'
       |    else concat($type1, ' ', $type2, ' ', $type3) end as p_type,
       |  cast(case id % 20 when 0 then 5 when 1 then 3 when 2 then 10 when 3 then 15
       |    else ${hashed("id", 48, 50)} + 1 end as int) as p_size,
       |  case id % 20 when 0 then 'MED BOX' when 1 then 'SM BOX' when 2 then 'LG BOX'
       |    else concat($size, ' ', $box) end as p_container,
       |  ${money("90000 + id * 10")} as p_retailprice,
       |  ${nullEvery(9, "'linh kiện'")} as p_comment
       |from range(0, 200, 1, 2)""".stripMargin
  }

  // Mỗi mặt hàng có 4 nhà cung cấp, lineitem dùng đúng công thức này
  private def partsupp: String =
    s"""select id div 4 + 1 as ps_partkey,
       |  pmod(id div 4 + 13 * (id % 4), 50) + 1 as ps_suppkey,
       |  cast(if(id = 61, 9999, ${hashed("id", 51, 9999)} + 1) as int) as ps_availqty,
       |  ${money(s"${hashed("id", 52, 99900)} + 100")} as ps_supplycost,
       |  ${nullEvery(8, "'tồn kho'")} as ps_comment
       |from range(0, 800, 1, 2)""".stripMargin

  private def orders: String = {
    val priorities = Seq("1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW")
    val customerIndex = hashed("id", 61, 100)
    s"""select id + 1 as o_orderkey,
       |  cast(if(pmod(id + 1, 100) = 11, 7,
       |    $customerIndex + $customerIndex div 2 + 1) as bigint) as o_custkey,
       |  if(pmod(id + 1, 50) = 3, 'F', ${pickHashed(Seq("F", "O", "P"), "id", 62)})
       |    as o_orderstatus,
       |  ${money(s"100000 + ${hashed("id", 63, 40000000)}")} as o_totalprice,
       |  ${orderDate("id + 1")} as o_orderdate,
       |  ${pickHashed(priorities, "id", 64)} as o_orderpriority,
       |  ${nullEvery(23, "concat('Clerk#', cast(id % 20 as string))")} as o_clerk,
       |  0 as o_shippriority,
       |  if(id % 10 = 4, 'xin special giao requests',
       |    ${nullEvery(97, "'đơn thường'")}) as o_comment
       |from range(0, 1500, 1, 2)""".stripMargin
  }

  // Bốn dòng mỗi đơn, 10 đơn có thêm 4 dòng cho q18. Nhóm saudi, french, forest cho q21, q7, q20
  private def lineitem: String = {
    val modes = Seq("AIR", "FOB", "MAIL", "RAIL", "REG AIR", "SHIP", "TRUCK")
    val instructions =
      Seq("DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN")
    val numbered =
      """select id,
        |  if(id < 6000, id div 4 + 1, (id - 6000) div 4 * 100 + 7) as ok,
        |  cast(if(id < 6000, id % 4, id % 4 + 4) + 1 as int) as ln
        |from range(0, 6040, 1, 2)""".stripMargin
    val marked =
      s"""select *, pmod(ok, 50) = 3 as saudi, pmod(ok, 100) = 11 as french,
         |  pmod(id, 400) = 11 as forest
         |from ($numbered)""".stripMargin
    val keyed =
      s"""select *,
         |  case when saudi and ln = 1 then 20 when french then 7 when forest then 15
         |    else ${hashed("id", 71, 200)} end as p,
         |  case when saudi and ln = 1 then 0 when french then 0 when forest then 1
         |    else ${hashed("id", 72, 4)} end as i,
         |  ${orderDate("ok")} as od
         |from ($marked)""".stripMargin
    val shipped =
      s"""select *, pmod(p, 20) < 3 and id % 3 = 0 as air,
         |  if(forest, date'1994-06-01', date_add(od, ${hashed("id", 73, 121)} + 1)) as sd
         |from ($keyed)""".stripMargin
    val dated =
      s"""select *, date_add(sd, ${hashed("id", 74, 30)} + 1) as rd,
         |  case when saudi and ln = 1 then sd when saudi then date_add(sd, 40)
         |    else date_add(od, 30 + ${hashed("id", 75, 61)}) end as cd,
         |  case when pmod(ok, 100) = 7 and ok < 1000 then 50
         |    when air then case pmod(p, 20) when 0 then 15 when 1 then 5 else 25 end
         |    else ${hashed("id", 76, 50)} + 1 end as qty
         |from ($shipped)""".stripMargin
    s"""select ok as l_orderkey,
       |  cast(p + 1 as bigint) as l_partkey,
       |  cast(pmod(p + 13 * i, 50) + 1 as bigint) as l_suppkey,
       |  ln as l_linenumber,
       |  cast(qty as decimal(12,2)) as l_quantity,
       |  ${money(s"qty * (90000 + ${hashed("id", 77, 10000)})")} as l_extendedprice,
       |  ${money(hashed("id", 78, 11))} as l_discount,
       |  ${money(hashed("id", 79, 9))} as l_tax,
       |  if(rd <= date'1995-06-17', ${pickHashed(Seq("R", "A"), "id", 80)}, 'N')
       |    as l_returnflag,
       |  if(sd <= date'1995-06-17', 'F', 'O') as l_linestatus,
       |  sd as l_shipdate, cd as l_commitdate, rd as l_receiptdate,
       |  if(air, 'DELIVER IN PERSON', ${pickHashed(instructions, "id", 81)}) as l_shipinstruct,
       |  if(air, 'AIR', ${pickHashed(modes, "id", 82)}) as l_shipmode,
       |  ${nullEvery(31, "'ghi chú'")} as l_comment
       |from ($dated)""".stripMargin
  }

  private def tables: Seq[(String, String)] = Seq(
    "region" -> region, "nation" -> nation, "supplier" -> supplier, "customer" -> customer,
    "part" -> part, "partsupp" -> partsupp, "orders" -> orders, "lineitem" -> lineitem)

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()
    tables.foreach { case (name, query) =>
      val path = new File(base, name)
      writeParquet(spark.sql(query), path)
      spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView(name)
    }
  }

  override def afterAll(): Unit = {
    try {
      tables.foreach { case (name, _) => spark.catalog.dropTempView(name) }
      Utils.deleteRecursively(base)
    } finally super.afterAll()
  }

  // Câu truy vấn

  private def tpch(name: String): String = {
    val path = Paths.get(sys.props("spark.test.home"),
      "sql", "core", "src", "test", "resources", "tpch", s"$name.sql")
    new String(Files.readAllBytes(path), StandardCharsets.UTF_8)
  }

  private def checkTpch(query: String, confs: (String, String)*): SparkPlan = {
    val (_, plan) = compare(query, confs)
    assert(nativePlans(plan).nonEmpty, s"Câu truy vấn chạy hoàn toàn bằng Spark:\n$plan")
    info(s"Spark chạy: ${fallbacks(plan)}")
    plan
  }

  // Gộp không khoá luôn trả một dòng, nên đòi thêm ít nhất một giá trị khác null
  private def checkHasRows(query: String): Unit =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val rows = spark.sql(query).collect()
      assert(rows.exists(_.toSeq.exists(_ != null)), s"Câu truy vấn không có dữ liệu: $query")
    }

  (1 to 22).map(i => s"q$i").foreach { name =>
    test(s"TPC-H $name") {
      val query = tpch(name)
      checkHasRows(query)
      configurations.foreach { case (label, confs) =>
        withClue(s"$label: ") {
          checkTpch(query, confs: _*)
        }
      }
    }
  }

  test("q1 và q6 chạy lọc, chiếu và bước gộp Partial bằng Rust") {
    Seq("q1", "q6").foreach { name =>
      val plan = checkTpch(tpch(name))
      val operators = nativePlans(plan).collect { case n: NativeExec => n.operators }.flatten
      assert(operators.size >= 3, s"$name chỉ có $operators\n$plan")
      assert(operators.exists(_.isInstanceOf[FilterExec]), plan)
      assert(operators.exists(_.isInstanceOf[HashAggregateExec]), plan)
      val left = collectWithSubqueries(plan) {
        case f: FilterExec => f
        case p: ProjectExec => p
        case a: HashAggregateExec if a.aggregateExpressions.forall(_.mode == Partial) &&
            a.requiredChildDistributionExpressions.isEmpty => a
      }
      assert(left.isEmpty, s"$name còn toán tử chạy bằng Spark: $left\n$plan")
    }
  }
}
