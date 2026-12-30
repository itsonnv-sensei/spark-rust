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
import java.nio.file.Files

import scala.collection.mutable
import scala.util.Random
import scala.util.control.NonFatal

import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener

/** Một định dạng file: tên ngắn, nguồn dữ liệu và dòng số ngẫu nhiên riêng. */
case class RandomFileFormat(name: String, source: String, stream: Int)

object RandomFileFormat {
  val Parquet: RandomFileFormat = RandomFileFormat("parquet", "parquet", 101)
  val Orc: RandomFileFormat = RandomFileFormat("orc", "orc", 102)
  // Tên ngắn avro nằm ở gói spark-avro, nên dùng thẳng lớp định dạng của module sql core
  val Avro: RandomFileFormat =
    RandomFileFormat("avro", "org.apache.spark.sql.avro.AvroFileFormat", 103)
  val Csv: RandomFileFormat = RandomFileFormat("csv", "csv", 104)
  val Json: RandomFileFormat = RandomFileFormat("json", "json", 105)
}

/** Chỗ đặt điều kiện lọc: cột hoặc trường lồng. Chỗ không so được chỉ xét null. */
case class RandomFilterTarget(
    path: String, sqlType: String, constants: Seq[String], comparable: Boolean)

/** Cột của bảng ghi file, có bộ sinh trải khắp miền và bộ sinh giá trị vừa phải. */
case class RandomFileColumn(
    name: String,
    sqlType: String,
    edge: Random => String,
    moderate: Random => String,
    targets: Seq[RandomFilterTarget],
    wider: Option[String] = None)

/** Các kiểu cột được ghi file, gồm cả TIME, INTERVAL và kiểu lồng nhau. */
object RandomFileTypes {
  import RandomValues.{edges, mild, pick, quote, randomValue}
  import SqlKind._

  private val TimeBounds =
    Seq("TIME '00:00:00'", "TIME '12:00:00'", "TIME '23:59:59.999999'")

  private val YearMonthBounds = Seq("INTERVAL '0-0' YEAR TO MONTH",
    "INTERVAL '-1-1' YEAR TO MONTH", "INTERVAL '178956970-7' YEAR TO MONTH",
    "INTERVAL '-178956970-8' YEAR TO MONTH")

  private val DayTimeBounds = Seq("INTERVAL '0 00:00:00' DAY TO SECOND",
    "INTERVAL '-1 00:00:00.000001' DAY TO SECOND",
    "INTERVAL '106751991 04:00:54.775807' DAY TO SECOND",
    "INTERVAL '-106751991 04:00:54.775808' DAY TO SECOND")

  // Không NaN, không số 0, ngày giờ gần đây nên engine tự đọc được cả ORC
  private def usual(kind: SqlKind, r: Random): String = kind match {
    case Bool => r.nextBoolean().toString
    case I8 => s"(${r.nextInt(100) - 50}Y)"
    case I16 => s"(${r.nextInt(2000) - 1000}S)"
    case I32 => s"(${r.nextInt(2000) - 1000})"
    case I64 => s"(${(r.nextInt(2000) - 1000) * 1000000007L}L)"
    case F32 | F64 => s"cast('${(r.nextInt(2000) - 1000) * 0.5 + 0.25}' as ${kind.sql})"
    case Dec(_, _) => s"cast('${r.nextInt(1999) - 999}' as ${kind.sql})"
    case Str => quote(pick(r, Seq("a", "ab", "chữ", "😀", "k")) + r.nextInt(100))
    case Bin => "X'%02X%02X'".format(r.nextInt(256), r.nextInt(256))
    case Day => s"date_from_unix_date(${10957 + r.nextInt(8000)})"
    case Ts => s"timestamp_seconds(${1600000000 + r.nextInt(100000000)})"
    case Ntz => s"cast(timestamp_seconds(${1600000000 + r.nextInt(100000000)}) as timestamp_ntz)"
    case other => pick(r, mild(other))
  }

  private def scalar(
      name: String, kind: SqlKind, wider: Option[String] = None): RandomFileColumn = {
    val edge: Random => String =
      r => if (r.nextBoolean()) pick(r, edges(kind)) else randomValue(kind, r)
    RandomFileColumn(name, kind.sql, edge, r => usual(kind, r),
      Seq(RandomFilterTarget(name, kind.sql, edges(kind), comparable = true)), wider)
  }

  private def temporal(
      name: String,
      sqlType: String,
      bounds: Seq[String],
      value: Random => String): RandomFileColumn = {
    val edge: Random => String = r => if (r.nextBoolean()) pick(r, bounds) else value(r)
    RandomFileColumn(name, sqlType, edge, value,
      Seq(RandomFilterTarget(name, sqlType, bounds, comparable = true)))
  }

  private def nested(
      name: String,
      sqlType: String,
      value: Random => String,
      inner: RandomFilterTarget*): RandomFileColumn =
    RandomFileColumn(name, sqlType, value, value, present(name) +: inner)

  private def present(path: String): RandomFilterTarget =
    RandomFilterTarget(path, "", Nil, comparable = false)

  private def leaf(path: String, kind: SqlKind): RandomFilterTarget =
    RandomFilterTarget(path, kind.sql, edges(kind) ++ mild(kind), comparable = true)

  private def number(r: Random): String =
    if (r.nextInt(6) == 0) "cast(null as int)" else s"(${r.nextInt(21) - 10})"

  private def word(r: Random): String =
    if (r.nextInt(6) == 0) "cast(null as string)" else randomValue(Str, r)

  private def ints(r: Random): String =
    Seq.fill(r.nextInt(4))(number(r)).mkString("array(", ", ", ")")

  private def words(r: Random): String =
    Seq.fill(r.nextInt(4))(word(r)).mkString("array(", ", ", ")")

  private def keyed(r: Random, value: Random => String): String =
    Seq("a", "b", "c").filter(_ => r.nextBoolean())
      .map(key => s"'$key', ${value(r)}").mkString("map(", ", ", ")")

  private def couple(r: Random): String = s"named_struct('a', ${number(r)}, 'b', ${word(r)})"

  private def couples(r: Random): String =
    Seq.fill(r.nextInt(3)) {
      if (r.nextInt(6) == 0) {
        "cast(null as struct<x:int,y:string>)"
      } else {
        s"named_struct('x', ${number(r)}, 'y', ${word(r)})"
      }
    }.mkString("array(", ", ", ")")

  private def deep(r: Random): String = {
    val inner = if (r.nextInt(6) == 0) {
      "cast(null as struct<c:int,d:string>)"
    } else {
      s"named_struct('c', ${number(r)}, 'd', ${word(r)})"
    }
    val middle = if (r.nextInt(8) == 0) {
      "cast(null as struct<b:struct<c:int,d:string>,e:array<int>>)"
    } else {
      s"named_struct('b', $inner, 'e', ${ints(r)})"
    }
    s"named_struct('a', $middle, 'f', cast(${number(r)} as decimal(10,2)))"
  }

  val All: Seq[RandomFileColumn] = Seq(
    scalar("c_bool", Bool),
    scalar("c_i8", I8, Some("int")),
    scalar("c_i16", I16, Some("bigint")),
    scalar("c_i32", I32, Some("bigint")),
    scalar("c_i64", I64),
    scalar("c_f32", F32, Some("double")),
    scalar("c_f64", F64),
    scalar("c_d5", Dec(5, 2), Some("decimal(12,4)")),
    scalar("c_d10", Dec(10, 0), Some("decimal(20,2)")),
    scalar("c_d18", Dec(18, 6), Some("decimal(24,6)")),
    scalar("c_d38", Dec(38, 18)),
    scalar("c_str", Str),
    scalar("c_str2", Str),
    scalar("c_bin", Bin),
    scalar("c_day", Day),
    scalar("c_ts", Ts),
    scalar("c_ntz", Ntz),
    temporal("c_time", "time", TimeBounds, r =>
      "TIME '%02d:%02d:%02d.%06d'".format(
        r.nextInt(24), r.nextInt(60), r.nextInt(60), r.nextInt(1000000))),
    temporal("c_ym", "interval year to month", YearMonthBounds, r =>
      s"make_ym_interval(${r.nextInt(200) - 100}, ${r.nextInt(12)})"),
    temporal("c_dt", "interval day to second", DayTimeBounds, r =>
      s"make_dt_interval(${r.nextInt(2000) - 1000}, ${r.nextInt(24)}, ${r.nextInt(60)}, " +
        s"${r.nextInt(60)}.5)"),
    nested("c_ints", "array<int>", ints),
    nested("c_strs", "array<string>", words),
    nested("c_map", "map<string,int>", r => keyed(r, number)),
    nested("c_struct", "struct<a:int,b:string>", couple,
      leaf("c_struct.a", I32), leaf("c_struct.b", Str)),
    nested("c_pairs", "array<struct<x:int,y:string>>", couples),
    nested("c_lists", "map<string,array<int>>", r => keyed(r, ints)),
    nested("c_deep", "struct<a:struct<b:struct<c:int,d:string>,e:array<int>>,f:decimal(10,2)>",
      deep, present("c_deep.a"), present("c_deep.a.b"), present("c_deep.a.e"),
      leaf("c_deep.a.b.c", I32), leaf("c_deep.a.b.d", Str), leaf("c_deep.f", Dec(10, 2))))

  private def isTemporal(column: RandomFileColumn): Boolean =
    column.sqlType == "time" || column.sqlType.startsWith("interval")

  /** Định dạng ghi và đọc được cột này. */
  def supports(format: RandomFileFormat, column: RandomFileColumn): Boolean = format.name match {
    case "csv" => column.sqlType != "binary" && !column.sqlType.contains("<")
    case "json" => column.sqlType != "binary"
    case _ => true
  }

  /** Engine tự đọc được cột này, theo mục 10 của bảng hỗ trợ. */
  def engineReads(format: RandomFileFormat, column: RandomFileColumn): Boolean =
    format.name match {
      case "csv" => !isTemporal(column)
      case "json" => !isTemporal(column) && column.sqlType != "float"
      case _ => true
    }

  /** Kiểu khai báo khi đọc. Avro lưu tinyint và smallint thành int. */
  def readType(format: RandomFileFormat, column: RandomFileColumn): String =
    if (format.name == "avro" && (column.sqlType == "tinyint" || column.sqlType == "smallint")) {
      "int"
    } else {
      column.sqlType
    }

  /** Kiểu rộng hơn để đọc lại, nếu có. */
  def wider(format: RandomFileFormat, column: RandomFileColumn): Option[String] =
    if (column.sqlType == "date" && format.name == "parquet") {
      Some("timestamp_ntz")
    } else {
      column.wider
    }
}

/**
 * Ghi bảng ngẫu nhiên bằng Spark và bằng engine rồi đọc chéo, kèm bộ lọc đẩy xuống ngẫu nhiên.
 */
class FileRandomSuite extends RandomQueries {
  import RandomFileFormat.{Avro, Csv, Json, Orc, Parquet}
  import RandomValues.{pick, quote, valuesQuery}

  private val BaseRows = 240
  private val Copies = 12
  private val QueriesPerCase = 6
  private val StampFormat = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"

  private val Operators = Seq("=", "<", "<=", ">", ">=", "<=>")

  private val Prefixes = Seq("", "a", "ab", "chữ", "😀", "k1", "é", "İ", "1", " ", "-")

  // Spark không đẩy bộ lọc xuống là đáp án khi bản đẩy xuống của hai bên khác nhau
  private val NoPushdown = Seq(
    "spark.sql.parquet.filterPushdown" -> "false",
    "spark.sql.orc.filterPushdown" -> "false",
    "spark.sql.avro.filterPushdown.enabled" -> "false",
    "spark.sql.csv.filterPushdown.enabled" -> "false",
    "spark.sql.json.filterPushdown.enabled" -> "false")

  private val RowReader = Seq(
    "spark.sql.parquet.enableVectorizedReader" -> "false",
    "spark.sql.orc.enableVectorizedReader" -> "false")

  private val PartitionTarget =
    RandomFilterTarget("p", "int", Seq("0", "1", "2"), comparable = true)

  // Hai cột chỉ có trong schema khi đọc, không có trong file
  private val Added = Seq(
    RandomFilterTarget("them_i", "int", Seq("1"), comparable = true),
    RandomFilterTarget("them_s", "string", Seq("'a'"), comparable = true))

  private sealed trait FilePredicate {
    def sql: String
    def smaller: Iterator[FilePredicate]
  }

  private case class Atom(sql: String) extends FilePredicate {
    override def smaller: Iterator[FilePredicate] = Iterator.empty
  }

  private case class Negated(child: FilePredicate) extends FilePredicate {
    override def sql: String = s"(not ${child.sql})"
    override def smaller: Iterator[FilePredicate] =
      Iterator(child) ++ child.smaller.map(Negated(_))
  }

  private case class Combined(operator: String, left: FilePredicate, right: FilePredicate)
    extends FilePredicate {
    override def sql: String = s"(${left.sql} $operator ${right.sql})"
    override def smaller: Iterator[FilePredicate] = Iterator(left, right) ++
      left.smaller.map(l => copy(left = l)) ++ right.smaller.map(r => copy(right = r))
  }

  private case class FileQuery(
      view: String, columns: Seq[String], filter: Option[FilePredicate]) {
    def sql: String =
      s"select ${columns.mkString(", ")} from $view" + filter.fold("")(p => s" where ${p.sql}")

    def smaller: Iterator[FileQuery] =
      filter.iterator.flatMap(_.smaller).map(p => copy(filter = Some(p))) ++
        columns.indices.iterator.filter(i => columns(i) != "id")
          .map(i => copy(columns = columns.patch(i, Nil, 1)))
  }

  /** Cách ghi và đọc của một ca. */
  private case class Layout(
      format: RandomFileFormat,
      columns: Seq[RandomFileColumn],
      moderate: Boolean,
      partitioned: Boolean,
      sortBy: Option[String],
      shared: Map[String, String],
      sparkOnly: Map[String, String],
      readOptions: Map[String, String],
      writeConfs: Seq[(String, String)],
      readConfs: Seq[(String, String)]) {

    def summary: String =
      s"định dạng ${format.name}, ghi $shared, thêm cho Spark $sparkOnly, đọc $readOptions, " +
        s"cấu hình ghi $writeConfs, phân vùng $partitioned, xếp theo $sortBy, " +
        s"dữ liệu vừa phải $moderate\n" +
        columns.map(c => s"${c.name} ${c.sqlType}").mkString("cột: id, ", ", ", ", p")
  }

  /** Số lần engine thật sự ghi và đọc file trong một test. */
  private class Usage {
    var reads = 0L
    var writes = 0
  }

  private def optionsFor(
      format: RandomFileFormat,
      columns: Seq[RandomFileColumn],
      random: Random,
      plain: Boolean): (Map[String, String], Map[String, String], Map[String, String]) = {
    def one(values: String*): String = pick(random, values)
    def maybe(key: String, value: String): Map[String, String] =
      if (!plain && random.nextBoolean()) Map(key -> value) else Map.empty[String, String]
    def codec(usual: String, values: String*): Map[String, String] =
      Map("compression" -> (if (plain) usual else pick(random, values)))
    val split = maybe("maxRecordsPerFile", "1100")
    val stamps: Map[String, String] = if (plain || random.nextBoolean()) {
      Map("timestampFormat" -> StampFormat, "timestampNTZFormat" -> StampFormat)
    } else {
      Map.empty
    }
    val target = pick(random, columns).name
    val none: Map[String, String] = Map.empty
    format.name match {
      case "parquet" =>
        val shared = codec("snappy", "none", "snappy", "gzip", "zstd") ++ split ++
          maybe("parquet.block.size", one("4096", "16384")) ++
          maybe("parquet.page.size", "1024") ++
          maybe("parquet.enable.dictionary", "false") ++
          maybe(s"parquet.bloom.filter.enabled#$target", "true")
        (shared, maybe("compression", "lz4_raw"), none)
      case "orc" =>
        val shared = codec("zlib", "none", "zlib", "snappy", "lz4", "zstd") ++ split ++
          maybe("orc.stripe.size", "4096") ++
          maybe("orc.compress.size", "1024") ++
          maybe("orc.row.index.stride", "1000")
        // Engine không ghi các khoá này nên chỉ bản Spark ghi có
        val extra = maybe("orc.bloom.filter.columns", target) ++
          maybe("orc.dictionary.key.threshold", one("0.0", "1.0")) ++
          maybe("orc.rows.between.memory.checks", "100")
        (shared, extra, none)
      case "avro" =>
        (codec("snappy", "uncompressed", "snappy", "deflate", "zstandard") ++ split, none, none)
      case "csv" =>
        val separator = one(",", ";", "|", "\t")
        val dialect = if (plain) {
          Map("header" -> "true") ++ stamps
        } else {
          Map("header" -> one("true", "false"), "sep" -> separator) ++ stamps
        }
        val shared = codec("none", "none", "gzip", "deflate") ++ split ++ dialect ++
          maybe("quoteAll", "true")
        (shared, none, dialect ++ maybe("multiLine", "true"))
      case _ =>
        val shared = codec("none", "none", "gzip", "deflate") ++ split ++ stamps ++
          maybe("ignoreNullFields", "false")
        (shared, none, stamps)
    }
  }

  // Ca đầu của mỗi định dạng chỉ dùng phần engine chắc chắn ghi và đọc được
  private def layoutFor(format: RandomFileFormat, random: Random, plain: Boolean): Layout = {
    val supported = RandomFileTypes.All.filter(RandomFileTypes.supports(format, _))
    val usable = if (plain || random.nextBoolean()) {
      supported.filter(RandomFileTypes.engineReads(format, _))
    } else {
      supported
    }
    val columns = random.shuffle(usable).take(6 + random.nextInt(8))
    val moderate = plain || random.nextBoolean()
    val partitioned = !plain && random.nextInt(3) == 0
    val sortable = columns.filter(c => c.targets.exists(t => t.comparable && t.path == c.name))
    val sortBy =
      if (sortable.nonEmpty && random.nextBoolean()) Some(pick(random, sortable).name) else None
    val (shared, sparkOnly, readOptions) = optionsFor(format, columns, random, plain)
    val writeConfs = Seq(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
      "spark.sql.avro.datetimeRebaseModeInWrite" -> "CORRECTED",
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> pick(random, Seq("INT96", "TIMESTAMP_MICROS")))
    val batch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key ->
      pick(random, Seq("100", "1000", "10000"))
    val splits = if (random.nextInt(3) == 0) {
      Seq(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "16384",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0")
    } else {
      Nil
    }
    val readConfs = if (plain) Nil else batch +: splits
    Layout(format, columns, moderate, partitioned, sortBy, shared, sparkOnly, readOptions,
      writeConfs, readConfs)
  }

  /** Tạo bảng nguồn, trả một số giá trị của từng cột để làm hằng trong bộ lọc. */
  private def createSource(layout: Layout, random: Random): Map[String, Seq[String]] = {
    val seen = layout.columns.map(c => c.name -> mutable.ArrayBuffer.empty[String]).toMap
    val columns = layout.columns.map { column =>
      val generate = if (layout.moderate) column.moderate else column.edge
      TableColumn(column.name, column.sqlType, r => {
        val value = generate(r)
        if (seen(column.name).size < 40) seen(column.name) += value
        value
      })
    }
    val partition = TableColumn("p", "int", r => r.nextInt(3).toString)
    createData("file_base", valuesQuery(random, BaseRows, columns :+ partition), partitions = 1)
    val names = (layout.columns.map(_.name) :+ "p").mkString(", ")
    // Nhân bản dòng để đủ lớn cho nhiều row group mà câu values vẫn ngắn
    createData("file_src", s"select id * $Copies + k as id, $names from file_base " +
      s"lateral view explode(sequence(0, ${Copies - 1})) copies as k", partitions = 2)
    seen.map { case (name, values) => name -> values.toSeq }
  }

  private def writesNatively(plan: SparkPlan): Boolean = collectWithSubqueries(plan) {
    case command: CommandResultExec =>
      collectWithSubqueries(command.commandPhysicalPlan) { case w: NativeWriteFilesExec => w }
    case w: NativeWriteFilesExec => Seq(w)
  }.flatten.nonEmpty

  /** Ghi bảng nguồn vào thư mục, trả true khi có nút ghi bằng Rust. */
  private def write(layout: Layout, dir: File, engine: Boolean): Boolean = {
    val plans = mutable.ArrayBuffer.empty[SparkPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, duration: Long): Unit =
        plans.synchronized(plans += qe.executedPlan)

      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    spark.sparkContext.listenerBus.waitUntilEmpty()
    spark.listenerManager.register(listener)
    try {
      withSQLConf(withEngine(layout.writeConfs, engine): _*) {
        val rows = spark.sql("select * from file_src where id >= 0")
        val keys = (if (layout.partitioned) Seq("p") else Nil) ++ layout.sortBy.toSeq
        val ordered =
          if (keys.isEmpty) rows else rows.sortWithinPartitions(keys.head, keys.tail: _*)
        val options = if (engine) layout.shared else layout.shared ++ layout.sparkOnly
        val writer = ordered.write.format(layout.format.source).options(options)
        (if (layout.partitioned) writer.partitionBy("p") else writer).save(dir.getCanonicalPath)
      }
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.listenerManager.unregister(listener)
    }
    plans.synchronized(plans.toSeq).exists(writesNatively)
  }

  private def attemptWrite(layout: Layout, dir: File, engine: Boolean): Either[String, Boolean] =
    try Right(write(layout, dir, engine)) catch {
      case NonFatal(e) => Left(e.toString)
    }

  private def schema(layout: Layout, suffix: String): String = {
    val columns = layout.columns.map { column =>
      val wide = if (suffix == "_wide") RandomFileTypes.wider(layout.format, column) else None
      s"${column.name} ${wide.getOrElse(RandomFileTypes.readType(layout.format, column))}"
    }
    val added = if (suffix == "_extra") Added.map(t => s"${t.path} ${t.sqlType}") else Nil
    // CSV ghép theo vị trí nên cột thêm phải đứng sau cột p
    (Seq("id int") ++ columns ++ Seq("p int") ++ added).mkString(", ")
  }

  private def register(layout: Layout, dir: File, view: String): Unit =
    Seq("", "_extra", "_wide").foreach { suffix =>
      spark.read.schema(schema(layout, suffix)).format(layout.format.source)
        .options(layout.readOptions).load(dir.getCanonicalPath)
        .createOrReplaceTempView(view + suffix)
    }

  private def withEngine(
      confs: Seq[(String, String)], engine: Boolean): Seq[(String, String)] =
    confs :+ (NativeEngineConf.ENABLED.key -> engine.toString)

  private def answer(query: String, confs: Seq[(String, String)]): Option[Outcome] =
    withSQLConf(confs: _*) {
      try Some(outcomeOf(normalize(spark.sql(query)))) catch {
        case NonFatal(_) => None
      }
    }

  // Engine vẫn đúng khi giống Spark không đẩy bộ lọc, dù Spark đẩy bộ lọc cho kết quả khác
  private def matchesUnpruned(query: String, confs: Seq[(String, String)]): Boolean = {
    val truth = answer(query, withEngine(confs ++ NoPushdown, engine = false))
    truth.nonEmpty && answer(query, withEngine(confs, engine = true)) == truth
  }

  private def diverges(query: String, confs: Seq[(String, String)]): Boolean =
    differs(query, confs) && !matchesUnpruned(query, confs)

  private def discard(tally: Tally, error: String): Unit = {
    tally.queries += 1
    tally.unusable += 1
    if (tally.broken.size < 3) tally.broken += error.take(900)
  }

  /** So engine với Spark trên một câu đọc file, lệch thì thu nhỏ rồi ghi sổ. */
  private def compareScan(
      tally: Tally, layout: Layout, query: FileQuery, confs: Seq[(String, String)]): Unit =
    examine(query.sql, confs) match {
      case Left(error) => discard(tally, error)
      case Right(checked) =>
        tally.queries += 1
        if (checked.native) {
          tally.native += 1
        } else {
          checked.reasons.foreach(reason => tally.reasons(reason) += 1)
        }
        if (checked.difference.nonEmpty) {
          if (matchesUnpruned(query.sql, confs)) {
            tally.diverged += 1
          } else {
            val smallest = shrink(query)(_.smaller)(q => diverges(q.sql, confs))
            val difference = examine(smallest.sql, confs).toOption.flatMap(_.difference)
              .getOrElse("Chạy lại không còn lệch")
            record(tally, smallest.sql, confs, s"${layout.summary}\n$difference")
          }
        }
    }

  // Thống kê engine ghi mà sai thì Spark bỏ mất dòng khi đẩy bộ lọc
  private def checkStatistics(
      tally: Tally,
      layout: Layout,
      query: FileQuery,
      suffix: String,
      confs: Seq[(String, String)]): Unit = {
    val plain = withEngine(confs, engine = false)
    def lost(candidate: FileQuery, view: String): Boolean = {
      val sorted = candidate.copy(view = view + suffix).sql + " order by id"
      val truth = answer(sorted, plain ++ NoPushdown)
      truth.nonEmpty && answer(sorted, plain) != truth
    }
    // Bản Spark ghi cũng mất dòng thì là tật của Spark, không phải của file engine ghi
    def broken(candidate: FileQuery): Boolean =
      lost(candidate, "file_e") && !lost(candidate, "file_s")
    if (broken(query)) {
      val smallest = shrink(query)(_.smaller)(broken)
      record(tally, smallest.copy(view = "file_e" + suffix).sql + " order by id", plain,
        s"${layout.summary}\nSpark đẩy bộ lọc trên file engine ghi trả kết quả khác")
    }
  }

  private def atom(
      random: Random,
      layout: Layout,
      target: RandomFilterTarget,
      pool: Map[String, Seq[String]]): FilePredicate = {
    val path = target.path
    val presence = Seq(s"$path is null", s"$path is not null")
    if (!target.comparable) {
      Atom(s"(${pick(random, presence)})")
    } else {
      val all = pool.getOrElse(path, Nil) ++ target.constants
      // Bảng hỗ trợ đã ghi khác biệt của ORC khi lọc số thực với số 0 nên không sinh ra
      val usable =
        if (layout.format == Orc && (target.sqlType == "float" || target.sqlType == "double")) {
          all.filterNot(c => c.contains("'0.0'") || c.contains("'-0.0'"))
        } else {
          all
        }
      def constant: String = s"cast(${pick(random, usable)} as ${target.sqlType})"
      val text = random.nextInt(10) match {
        case 0 => pick(random, presence)
        case 1 => s"$path in ($constant, $constant, $constant)"
        case 2 => s"$path in ($constant, cast(null as ${target.sqlType}))"
        case 3 | 4 if target.sqlType == "string" =>
          s"$path like ${quote(pick(random, Prefixes) + "%")}"
        case _ => s"$path ${pick(random, Operators)} $constant"
      }
      Atom(s"($text)")
    }
  }

  private def predicate(
      random: Random,
      layout: Layout,
      targets: Seq[RandomFilterTarget],
      pool: Map[String, Seq[String]],
      depth: Int): FilePredicate = {
    def below: FilePredicate = predicate(random, layout, targets, pool, depth - 1)
    random.nextInt(if (depth > 0) 6 else 3) match {
      case 3 => Combined("and", below, below)
      case 4 => Combined("or", below, below)
      case 5 => Negated(below)
      case _ => atom(random, layout, pick(random, targets), pool)
    }
  }

  private def randomQuery(
      random: Random,
      layout: Layout,
      pool: Map[String, Seq[String]],
      suffix: String): FileQuery = {
    val added = if (suffix == "_extra") Added else Nil
    val targets = layout.columns.flatMap(_.targets) ++ added ++ Seq(PartitionTarget)
    val names = layout.columns.map(_.name) ++ added.map(_.path) ++ Seq("p")
    val chosen = random.shuffle(names).take(1 + random.nextInt(names.size))
    val columns = random.shuffle("id" +: chosen)
    // Cột đã xếp sẵn được lọc nhiều hơn để việc bỏ row group thật sự xảy ra
    val preferred = targets.filter(t => layout.sortBy.contains(t.path))
    val weighted = targets ++ preferred ++ preferred ++ preferred ++ preferred
    FileQuery("file_s" + suffix, columns, Some(predicate(random, layout, weighted, pool, 2)))
  }

  private def engineFiles(query: String, confs: Seq[(String, String)]): Long =
    withSQLConf(withEngine(confs, engine = true): _*) {
      try {
        val df = spark.sql(query)
        df.collect()
        nativePlans(df.queryExecution.executedPlan)
          .flatMap(_.metrics.get("nativeFiles")).map(_.value).sum
      } catch {
        case NonFatal(_) => 0L
      }
    }

  /** Nội dung từng file kèm thư mục phân vùng, bỏ tên file vì có mã ngẫu nhiên. */
  private def contents(dir: File): Seq[(String, String)] =
    Option(dir.listFiles()).toSeq.flatten.flatMap { file =>
      if (file.isDirectory) {
        contents(file).map { case (folder, text) => s"${file.getName}/$folder" -> text }
      } else if (file.getName.startsWith("part-")) {
        Seq("" -> new String(Files.readAllBytes(file.toPath), StandardCharsets.ISO_8859_1))
      } else {
        Nil
      }
    }.sorted

  /** Hai bộ file do hai bên ghi phải cho cùng dữ liệu khi Spark đọc. */
  private def compareWritten(
      tally: Tally, layout: Layout, sparkDir: File, engineDir: File): Unit = {
    val confs = withEngine(layout.readConfs, engine = false)
    val query = "select * from file_s order by id"
    answer(query, confs) match {
      case Some(expected @ Rows(_)) =>
        val actual = answer("select * from file_e order by id", confs)
        if (!actual.contains(expected)) {
          record(tally, query, confs,
            s"${layout.summary}\nDữ liệu hai bên ghi khác nhau\nSpark: $expected\nEngine: $actual")
        }
      case other => discard(tally, s"$query\n$other\n${layout.summary}")
    }
    // CSV và JSON không nén phải giống nhau từng byte
    val text = layout.format == Csv || layout.format == Json
    if (text && layout.shared.get("compression").contains("none")) {
      val expected = contents(sparkDir)
      val actual = contents(engineDir)
      if (expected != actual) {
        val at = expected.zipAll(actual, null, null).indexWhere { case (a, b) => a != b }
        record(tally, "ghi file_src", layout.writeConfs,
          s"${layout.summary}\nByte của file khác ở file thứ $at\n" +
            s"Spark: ${expected.lift(at).map(_.toString.take(600))}\n" +
            s"Engine: ${actual.lift(at).map(_.toString.take(600))}")
      }
    }
  }

  /** Các câu đọc trên hai bộ file, trả số file mà engine tự đọc. */
  private def compareScans(
      tally: Tally, layout: Layout, pool: Map[String, Seq[String]], random: Random): Long = {
    val everything = Seq("id") ++ layout.columns.map(_.name) ++ Seq("p")
    Seq("file_s", "file_e").foreach { view =>
      val query = FileQuery(view, everything, Some(Atom("id >= 0")))
      compareScan(tally, layout, query, layout.readConfs)
    }
    (0 until QueriesPerCase).iterator.takeWhile(_ => !tally.full).foreach { number =>
      val suffix = number % 3 match {
        case 1 => "_extra"
        case 2 => "_wide"
        case _ => ""
      }
      val query = randomQuery(random, layout, pool, suffix)
      // Trình đọc theo dòng của Spark không nới được mọi kiểu nên chỉ dùng với schema gốc
      val confs = if (suffix != "_wide" && random.nextInt(4) == 0) {
        layout.readConfs ++ RowReader
      } else {
        layout.readConfs
      }
      compareScan(tally, layout, query, confs)
      if (number % 2 == 0) {
        compareScan(tally, layout, query.copy(view = "file_e" + suffix), confs)
      } else if (!tally.full) {
        checkStatistics(tally, layout, query, suffix, confs)
      }
    }
    engineFiles("select * from file_s where id >= 0", layout.readConfs)
  }

  private def inspect(tally: Tally, format: RandomFileFormat, index: Int, used: Usage): Unit = {
    val random = randomFor(format.stream, index)
    val layout = layoutFor(format, random, plain = index == 0)
    val pool = createSource(layout, random)
    withTempPath { sparkDir =>
      withTempPath { engineDir =>
        attemptWrite(layout, sparkDir, engine = false) match {
          case Left(error) => discard(tally, s"${layout.summary}\n$error")
          case Right(_) =>
            attemptWrite(layout, engineDir, engine = true) match {
              case Left(error) =>
                record(tally, "ghi file_src", layout.writeConfs,
                  s"${layout.summary}\nEngine ghi lỗi: $error")
              case Right(native) =>
                if (native) used.writes += 1
                register(layout, sparkDir, "file_s")
                register(layout, engineDir, "file_e")
                compareWritten(tally, layout, sparkDir, engineDir)
                used.reads += compareScans(tally, layout, pool, random)
            }
        }
      }
    }
  }

  private def rounds(format: RandomFileFormat, cases: Int): Unit = {
    val tally = new Tally
    val used = new Usage
    (0 until cases).iterator.takeWhile(_ => !tally.full)
      .foreach(index => inspect(tally, format, index, used))
    finish(tally)
    assert(used.writes > 0, s"${format.name}: Rust chưa ghi file nào, hạt giống $seed")
    assert(used.reads > 0, s"${format.name}: Rust chưa tự đọc file nào, hạt giống $seed")
  }

  test("Parquet ghi đọc chéo và bộ lọc đẩy xuống giống Spark") {
    rounds(Parquet, cases = 6)
  }

  test("ORC ghi đọc chéo và bộ lọc đẩy xuống giống Spark") {
    rounds(Orc, cases = 5)
  }

  test("Avro ghi đọc chéo và bộ lọc đẩy xuống giống Spark") {
    rounds(Avro, cases = 3)
  }

  test("CSV ghi đọc chéo và bộ lọc đẩy xuống giống Spark") {
    rounds(Csv, cases = 3)
  }

  test("JSON ghi đọc chéo và bộ lọc đẩy xuống giống Spark") {
    rounds(Json, cases = 3)
  }
}
