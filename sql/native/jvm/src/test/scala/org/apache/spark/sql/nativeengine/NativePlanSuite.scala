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

import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, CombineFilters}
import org.apache.spark.sql.catalyst.optimizer.{PushDownPredicates, PushPredicateThroughNonJoin}
import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec}
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.QueryExecutionListener

/** Việc thay toán tử không được làm sai kế hoạch, sai kết quả hay quay về Spark không lý do. */
class NativePlanSuite extends NativeEngineTestBase {

  // Ngày giờ lấy ra dạng java.time để không bị đổi lịch với năm cổ.
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.DATETIME_JAVA8API_ENABLED.key, "true")

  // Tên cột, kiểu, giá trị của 8 dòng viết dạng SQL.
  private val columns: Seq[(String, String, Seq[String])] = Seq(
    ("id", "bigint", Seq("1", "2", "3", "4", "5", "6", "7", "8")),
    ("flag", "boolean",
      Seq("true", "false", "true", "false", "true", "false", "true", "true")),
    ("yes", "boolean", Seq.fill(8)("true")),
    ("no", "boolean", Seq.fill(8)("false")),
    ("b", "boolean",
      Seq("true", "false", "null", "true", "false", "null", "true", "false")),
    ("i8", "tinyint",
      Seq("'-128'", "'127'", "null", "'0'", "'-1'", "'1'", "'5'", "'5'")),
    ("i16", "smallint",
      Seq("'-32768'", "'32767'", "null", "'0'", "'-1'", "'1'", "'5'", "'5'")),
    ("i", "int",
      Seq("'-2147483648'", "'2147483647'", "null", "'0'", "'-1'", "'1'", "'5'", "'5'")),
    ("l", "bigint",
      Seq("'-9223372036854775808'", "'9223372036854775807'", "null", "'0'", "'-1'", "'1'",
        "'5'", "'5'")),
    ("f", "float",
      Seq("'NaN'", "'-0.0'", "null", "'0.0'", "'-Infinity'", "'Infinity'", "'1.4E-45'",
        "'3.4028235E38'")),
    ("d", "double",
      Seq("'NaN'", "'-0.0'", "null", "'0.0'", "'-Infinity'", "'Infinity'", "'4.9E-324'",
        "'1.7976931348623157E308'")),
    ("s", "string",
      Seq("''", "'tiếng Việt 漢字 😀'", "null", "X'ff00c3'", "'a'", "'a'", "'  '", "X'80'")),
    ("bin", "binary",
      Seq("X''", "X'00'", "null", "X'ff00c3'", "X'7f80'", "X'01'", "X'01'", "X'ff'")),
    ("dt", "date",
      Seq("'0001-01-01'", "'+10000-01-01'", "null", "'1582-10-04'", "'1582-10-10'",
        "'1969-12-31'", "'1970-01-01'", "'9999-12-31'")),
    ("ts", "timestamp",
      Seq("'0001-01-01 00:00:00'", "'+10000-01-01 00:00:00'", "null",
        "'1582-10-10 12:00:00'", "'1969-12-31 23:59:59.999999'", "'1900-01-01 00:00:00'",
        "'1970-01-01 00:00:00'", "'2024-11-03 01:30:00'")),
    ("ntz", "timestamp_ntz",
      Seq("'0001-01-01 00:00:00'", "'+10000-01-01 00:00:00'", "null",
        "'1582-10-10 12:00:00'", "'1969-12-31 23:59:59.999999'", "'1900-01-01 00:00:00'",
        "'1970-01-01 00:00:00'", "'2024-03-10 02:30:00'")),
    ("dec18", "decimal(18,2)",
      Seq("'-9999999999999999.99'", "'9999999999999999.99'", "null", "'0.00'", "'-0.01'",
        "'0.01'", "'1.50'", "'1.50'")),
    ("dec38", "decimal(38,0)",
      Seq(s"'-${"9" * 38}'", s"'${"9" * 38}'", "null", "'0'", "'-1'", "'1'", "'5'", "'5'")))

  private val notNullColumns = Set("id", "flag", "yes", "no")

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.udf.register("plus_one", (v: Long) => v + 1)
    spark.udf.register("is_even", (v: Long) => v % 2 == 0)

    val values = (0 until 8).map { row =>
      columns.map { case (_, dataType, cells) => s"cast(${cells(row)} as $dataType)" }
        .mkString("(", ", ", ")")
    }.mkString(", ")
    val names = columns.map(_._1).mkString(", ")
    val (rows, schema) = source(s"select * from values $values as v($names)")
    val typed = StructType(schema.map(f => f.copy(nullable = !notNullColumns(f.name))))

    view("t", spark.sparkContext.parallelize(rows, 3), typed)
    view("sparse", spark.sparkContext.parallelize(rows, 11), typed)
    view("empty", spark.sparkContext.parallelize(Seq.empty[InternalRow], 3), typed)
    view("nopart", spark.sparkContext.emptyRDD[InternalRow], typed)

    // Một cột duy nhất để bộ tối ưu không chèn thêm Project cắt cột.
    smallView("single", "select id from values (1L), (2L), (3L), (4L), (5L) as v(id)")
    smallView("arrays", "select id, array(id, 2L) as c from values (1L), (2L) as v(id)")
    smallView("maps", "select id, map('k', id) as c from values (1L), (2L) as v(id)")
    smallView("structs", "select id, struct(id as x) as c from values (1L), (2L) as v(id)")
    smallView("collated",
      "select id, cast(c as string collate utf8_lcase) as c " +
        "from values (1L, 'a'), (2L, 'A') as v(id, c)")
  }

  /** Lấy dòng dạng trong của Spark để giữ đúng từng byte, kể cả chuỗi không hợp lệ UTF-8. */
  private def source(query: String): (Seq[InternalRow], StructType) =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val df = spark.sql(query)
      (df.queryExecution.toRdd.map(_.copy()).collect().toSeq, df.schema)
    }

  private def view(name: String, rdd: RDD[InternalRow], schema: StructType): Unit =
    spark.internalCreateDataFrame(rdd, schema).createOrReplaceTempView(name)

  private def smallView(name: String, query: String): Unit = {
    val (rows, schema) = source(query)
    view(name, spark.sparkContext.parallelize(rows, 2), schema)
  }

  private def withAqe(aqe: Boolean): (String, String) =
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString

  // Giữ nguyên các tầng Project và Filter để dựng đúng hình dạng kế hoạch cần thử.
  private val keepLayers: (String, String) = SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
    Seq(PushDownPredicates, PushPredicateThroughNonJoin, CombineFilters, CollapseProject)
      .map(_.ruleName).mkString(",")

  /** Chuỗi hoá từng dòng, phân biệt -0.0 và so được mảng byte. */
  private def canonical(rows: Array[Row]): Seq[String] = rows.toSeq.map { row =>
    row.toSeq.map {
      case bytes: Array[Byte] => bytes.mkString("[", ",", "]")
      case v: Double => java.lang.Double.doubleToLongBits(v).toString
      case v: Float => java.lang.Float.floatToIntBits(v).toString
      case v => String.valueOf(v)
    }.mkString("|")
  }.sorted

  // Mỗi kiểu dữ liệu đi qua engine nguyên vẹn.
  columns.map(_._1).foreach { name =>
    test(s"đi qua engine nguyên vẹn: cột $name") {
      checkNative(s"select $name as c, yes as k from t")
    }
  }

  test("đi qua engine: đảo toàn bộ thứ tự cột") {
    checkNative(s"select ${columns.map(_._1).reverse.mkString(", ")} from t")
  }

  test("chuỗi không hợp lệ UTF-8 giữ đúng từng byte") {
    def bytes(engine: Boolean): (Seq[String], SparkPlan) =
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        val plan = spark.sql("select s, id from t where flag").queryExecution.executedPlan
        val result = plan.executeCollect().toSeq.map { row =>
          val value = if (row.isNullAt(0)) "null" else row.getUTF8String(0).getBytes.mkString(",")
          s"${row.getLong(1)}:$value"
        }
        (result.sorted, plan)
      }
    val (expected, _) = bytes(engine = false)
    val (actual, plan) = bytes(engine = true)
    assert(nativePlans(plan).nonEmpty, plan.toString)
    assert(actual == expected)
  }

  // Các dạng Project.
  Seq(
    "trùng cột" -> "select s, s, id, s from t",
    "trùng tên cột" -> "select s as x, i as x, id as x from t",
    "bỏ cột ở giữa" -> "select id, s, dec38 from t",
    "chỉ có hằng số" -> "select 1 as k from t",
    "trên bảng rỗng" -> "select s, id from empty",
    "trên bảng không có partition" -> "select s, id from nopart",
    "trên partition rỗng" -> "select s, id from sparse"
  ).foreach { case (name, query) =>
    test(s"Project $name") {
      checkNative(query)
    }
  }

  // Hằng số của từng kiểu, kèm hằng null cùng kiểu.
  Seq(
    "boolean" -> "false",
    "tinyint" -> "-128Y",
    "smallint" -> "32767S",
    "int" -> "-2147483648",
    "bigint" -> "9223372036854775807L",
    "float" -> "cast('NaN' as float)",
    "double" -> "-0.0D",
    "string" -> "cast(X'ff00c3' as string)",
    "string" -> "''",
    "binary" -> "X'00ff'",
    "date" -> "date'0001-01-01'",
    "timestamp" -> "timestamp'1969-12-31 23:59:59.999999'",
    "timestamp_ntz" -> "timestamp_ntz'1582-10-10 00:00:00'",
    "decimal(18,2)" -> "cast('-0.01' as decimal(18,2))",
    "decimal(38,0)" -> s"cast('${"9" * 38}' as decimal(38,0))"
  ).foreach { case (dataType, literal) =>
    test(s"hằng số và hằng null: $dataType $literal") {
      checkNative(s"select id, $literal as k, cast(null as $dataType) as n from t")
    }
  }

  // Lọc theo cột boolean không null: giữ một phần, giữ hết, loại hết.
  Seq("t", "sparse", "empty", "nopart").foreach { table =>
    test(s"Filter theo cột boolean trên bảng $table") {
      Seq("flag", "yes", "no").foreach { column =>
        checkNative(s"select * from $table where $column")
        checkNative(s"select s, id from $table where $column")
      }
    }
  }

  // Các tầng liền nhau chỉ được gộp thành đúng một NativePlan.
  Seq(
    "Project trên Filter" -> "select s, id from t where flag",
    "Filter trên Project" ->
      "select id, x from (select flag as x, id from t) a where x",
    "ba tầng xen kẽ" ->
      ("select k, x, y from (select x, k, y from " +
        "(select s as x, 1 as k, yes as y from t where flag) a where y) b")
  ).foreach { case (name, query) =>
    test(s"đoạn liền nhau có đúng một NativePlan: $name") {
      Seq(true, false).foreach { aqe =>
        val plan = checkNative(query, keepLayers, withAqe(aqe))
        assert(nativePlans(plan).size == 1, plan.toString)
      }
    }
  }

  // Toán tử Spark phía trên đoạn Rust, chạy cả khi AQE bật và tắt.
  private val segment = "(select s, i, d, id from t where flag)"

  Seq(
    "group by" -> s"select i, count(*), max(id) from $segment a group by i",
    "order by"-> s"select s, id from $segment a order by s desc nulls last, id",
    "order by giảm dần" -> s"select id, d from $segment a order by id desc",
    "join" -> (s"select a.id, a.s, b.d from $segment a " +
      s"join $segment b on a.id = b.id"),
    "distinct" -> s"select distinct s from $segment a"
  ).foreach { case (name, query) =>
    Seq(true, false).foreach { aqe =>
      test(s"$name phía trên đoạn Rust, AQE=$aqe") {
        checkNative(query, withAqe(aqe))
      }
    }
  }

  Seq(true, false).foreach { aqe =>
    test(s"group by số thực phía trên đoạn Rust, AQE=$aqe") {
      checkNative(s"select d, count(*) from $segment a group by d", withAqe(aqe))
    }
  }

  // Toán tử Spark nằm giữa hai đoạn Rust trong cùng một stage.
  Seq(
    "Filter có UDF" ->
      ("select s, id from (select id, s, yes from " +
        "(select * from t where flag) a where is_even(id)) b where yes"),
    "Project có UDF" ->
      ("select p, id from (select plus_one(id) as p, id, yes from " +
        "(select * from t where flag) a) b where yes")
  ).foreach { case (name, query) =>
    test(s"hai đoạn Rust kẹp $name") {
      Seq(true, false).foreach { aqe =>
        val plan = checkPartlyNative(query, FallbackReason.EXPRESSION, keepLayers, withAqe(aqe))
        assert(nativePlans(plan).size >= 2, plan.toString)
        assert(collect(plan) { case e: Exchange => e }.isEmpty, plan.toString)
      }
    }
  }

  // Mỗi mã lý do, chỉ dùng những thứ không bao giờ được hỗ trợ.
  Seq(
    (FallbackReason.DATA_TYPE, "GEOMETRY",
      "select id, st_geomfromwkb(x'0101000000000000000000f03f0000000000000040') as c from single"),
    (FallbackReason.COLLATION, "đối số", "select c rlike 'a.' as n, id from collated"),
    (FallbackReason.COLLATION, "kết quả", "select initcap(c) as c, id from collated"),
    (FallbackReason.EXPRESSION, "UDF trong Project", "select plus_one(id) as p, id from single"),
    (FallbackReason.EXPRESSION, "UDF trong Filter", "select id from single where is_even(id)"),
    (FallbackReason.NON_DETERMINISTIC, "shuffle",
      "select id, shuffle(array(id, 1, 2), 42) as r from single"),
    (FallbackReason.OPERATOR, "limit", "select id from single limit 3"),
    (FallbackReason.OPERATOR, "range", "select id from range(5)")
  ).foreach { case (reason, name, query) =>
    test(s"quay về Spark với lý do $reason: $name") {
      Seq(true, false).foreach(aqe => checkFallback(query, reason, withAqe(aqe)))
    }
  }

  test("kiểu lồng nhau và hàm theo vị trí chạy bằng Rust") {
    Seq("select c, id from arrays", "select c, id from maps", "select c, id from structs",
      "select id from arrays", "select id, array(1, 2) as a from single",
      "select id, rand(42) as r, monotonically_increasing_id() as m, spark_partition_id() as p " +
        "from single").foreach { query =>
      Seq(true, false).foreach(aqe => checkNative(query, withAqe(aqe)))
    }
  }

  test("tắt engine thì không thay và không ghi lý do, bật lại thì thay") {
    val query = "select plus_one(id) as p, s from (select * from t where flag) a"
    def planWith(enabled: Boolean): SparkPlan =
      withSQLConf(NativeEngineConf.ENABLED.key -> enabled.toString) {
        val df = spark.sql(query)
        df.collect()
        df.queryExecution.executedPlan
      }
    Seq(true, false, true).foreach { enabled =>
      val plan = planWith(enabled)
      assert(nativePlans(plan).nonEmpty == enabled, plan.toString)
      assert(fallbacks(plan).nonEmpty == enabled, s"${fallbacks(plan)}\n$plan")
    }
  }

  Seq(true, false).foreach { vectorized =>
    test(s"đọc Parquet có cột phân vùng, vectorized=$vectorized") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.sql("select id, flag, i, f, d, s, bin, dt, ts, ntz, dec18, dec38, " +
          "id % 3 as part from t").write.partitionBy("part").parquet(path)
        withTempView("pq") {
          spark.read.parquet(path).createOrReplaceTempView("pq")
          // Cột đọc từ Parquet đều nullable nên chỉ thử Project.
          Seq(
            "select s, part, id from pq",
            "select part, dec38, dec18, ntz, ts, dt, bin, s, d, f, i, flag, id from pq",
            "select part, s, id, 1 as k from pq",
            "select part, id from pq"
          ).foreach { query =>
            checkNative(query, SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> s"$vectorized")
          }
        }
      }
    }
  }

  test("đọc bảng đã cache rồi bỏ cache") {
    val cached = spark.table("t").repartition(3)
    cached.createOrReplaceTempView("cached_t")
    withTempView("cached_t") {
      val query = "select s, dec38, ts, id from cached_t where flag"
      cached.cache()
      try {
        val plan = checkNative(query)
        assert(collect(plan) { case s: InMemoryTableScanExec => s }.nonEmpty, plan.toString)
      } finally {
        cached.unpersist(blocking = true)
      }
      val plan = checkNative(query)
      assert(collect(plan) { case s: InMemoryTableScanExec => s }.isEmpty, plan.toString)
    }
  }

  test("cache kết quả của đoạn Rust") {
    val query = "select s, d, dec38, id from t where flag"
    val expected = withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      canonical(spark.sql(query).collect())
    }
    val df = spark.sql(query)
    df.cache()
    try {
      // Lần đầu dựng cache, lần sau đọc lại từ cache.
      assert(canonical(df.collect()) == expected)
      assert(canonical(df.collect()) == expected)
    } finally {
      df.unpersist(blocking = true)
    }
  }

  test("ReusedExchange không mất khi thay toán tử") {
    val side = "(select s, id from t where flag)"
    val query = s"select a.id, a.s, b.id as id2, b.s as s2 from $side a join $side b " +
      "on a.id = b.id"
    val confs = Seq(withAqe(false), SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")
    def reused(engine: Boolean): Int =
      withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> engine.toString): _*) {
        val df = spark.sql(query)
        df.collect()
        collect(df.queryExecution.executedPlan) { case r: ReusedExchangeExec => r }.size
      }
    checkNative(query, confs: _*)
    val expected = reused(engine = false)
    assert(expected > 0)
    assert(reused(engine = true) == expected)
  }

  Seq(true, false).foreach { aqe =>
    test(s"scalar subquery chứa đoạn Rust, AQE=$aqe") {
      val plan = checkNative(
        "select id, (select max(x) from (select s as k, id as x from t where flag) a) as m " +
          "from single", withAqe(aqe))
      assert(plan.exists {
        case native: NativeExec => native.scalarSubqueries.nonEmpty
        case _ => false
      } || aqe, plan)
    }

    test(s"broadcast join với một bên là đoạn Rust, AQE=$aqe") {
      val from = "select /*+ broadcast(r) */ l.id, r.s from single l "
      val plan = checkNative(
        from + "join (select s, id from t where flag) r on l.id = r.id", withAqe(aqe))
      assert(collect(plan) { case j: BroadcastHashJoinExec => j }.isEmpty, plan.toString)
      // Điều kiện phụ dùng sin nên phép nối ở lại Spark, hai bên vẫn là đoạn Rust
      val mixed = checkPartlyNative(
        from + "left join (select s, id from t where flag) r " +
          "on l.id = r.id and sin(l.id + r.id) < 2", FallbackReason.EXPRESSION, withAqe(aqe))
      assert(collect(mixed) { case j: BroadcastHashJoinExec => j }.nonEmpty, mixed.toString)
    }

    test(s"union hai đoạn Rust, AQE=$aqe") {
      val plan = checkNative(
        "select s, id from t where flag union all select s, id from t where yes",
        withAqe(aqe))
      assert(nativePlans(plan).size >= 2, plan.toString)
    }

    test(s"limit trên đoạn Rust, AQE=$aqe") {
      Seq(1, 3, 100).foreach { n =>
        checkNative(s"select s, id from t where flag limit $n", withAqe(aqe))
        checkNative(s"select s, id from sparse limit $n", withAqe(aqe))
      }
    }

    test(s"count(*) trên đoạn Rust, AQE=$aqe") {
      Seq("t where flag", "t where no", "sparse where yes", "empty where flag",
        "nopart where flag").foreach { from =>
        checkNative(s"select count(*) from (select s, id from $from) a", withAqe(aqe))
      }
    }

    test(s"ghi đoạn Rust ra Parquet rồi đọc lại, AQE=$aqe") {
      withSQLConf(withAqe(aqe)) {
        val query = "select id, s, bin, f, d, dt, ts, ntz, dec18, dec38 from t where flag"
        withTempPath { dir =>
          val off = s"${dir.getCanonicalPath}/off"
          val on = s"${dir.getCanonicalPath}/on"
          withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
            spark.sql(query).write.parquet(off)
          }

          val plans = new ConcurrentLinkedQueue[SparkPlan]()
          val listener = new QueryExecutionListener {
            override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
              plans.add(qe.executedPlan)
            override def onFailure(
                funcName: String, qe: QueryExecution, exception: Exception): Unit = ()
          }
          spark.sparkContext.listenerBus.waitUntilEmpty()
          spark.listenerManager.register(listener)
          try {
            spark.sql(query).write.parquet(on)
            spark.sparkContext.listenerBus.waitUntilEmpty()
          } finally {
            spark.listenerManager.unregister(listener)
          }

          val written = plans.asScala.toSeq.flatMap {
            case c: CommandResultExec => nativePlans(c.commandPhysicalPlan)
            case p => nativePlans(p)
          }
          assert(written.nonEmpty, plans.asScala.mkString("\n"))
          assert(canonical(spark.read.parquet(on).collect()) ==
            canonical(spark.read.parquet(off).collect()))
        }
      }
    }

    test(s"metric numOutputRows bằng số dòng thật, AQE=$aqe") {
      withSQLConf(withAqe(aqe)) {
        Seq("t where flag", "t where no", "sparse where yes", "empty where flag").foreach { from =>
          val df = spark.sql(s"select s, id from $from")
          val count = df.collect().length
          val plan = df.queryExecution.executedPlan
          val nodes = nativePlans(plan)
          assert(nodes.size == 1, plan.toString)
          assert(nodes.head.metrics("numOutputRows").value == count, s"$from\n$plan")
        }
      }
    }
  }

  test("kích thước batch và múi giờ phiên không đổi kết quả") {
    Seq(
      "select ts, ntz, dt, s, id from t where flag",
      s"select ${columns.map(_._1).reverse.mkString(", ")} from t",
      "select timestamp'2024-11-03 01:30:00' as k, ts, id from sparse"
    ).foreach { query =>
      Seq("UTC", "Asia/Ho_Chi_Minh", "America/Los_Angeles").foreach { zone =>
        val results = Seq(1, 3).map { batch =>
          val confs = Seq(
            SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> batch.toString,
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone)
          checkNative(query, confs: _*)
          withSQLConf(confs: _*)(canonical(spark.sql(query).collect()))
        }
        assert(results.distinct.size == 1, s"$zone: $query")
      }
    }
  }
}
