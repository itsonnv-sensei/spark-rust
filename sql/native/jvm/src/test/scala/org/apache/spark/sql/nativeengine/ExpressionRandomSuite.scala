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

import scala.util.Random

/** So engine với Spark trên cây biểu thức sinh ngẫu nhiên từ dữ liệu có nhiều giá trị biên. */
class ExpressionRandomSuite extends RandomQueries {
  import RandomValues._
  import SqlKind._

  private val BatchSize = 8
  private val RowCount = 200

  private val Columns: Seq[(String, SqlKind)] = Seq(
    "b1" -> Bool, "b2" -> Bool, "t1" -> I8, "h1" -> I16, "i1" -> I32, "i2" -> I32,
    "l1" -> I64, "l2" -> I64, "f1" -> F32, "d1" -> F64, "d2" -> F64, "m1" -> Dec(5, 2),
    "m2" -> Dec(10, 0), "m3" -> Dec(18, 6), "m4" -> Dec(38, 18), "m5" -> Dec(38, 0),
    "s1" -> Str, "s2" -> Str, "x1" -> Bin, "dt" -> Day, "ts" -> Ts, "tn" -> Ntz,
    "ai" -> Ints, "sa" -> Strs, "mp" -> IntMap, "st" -> Struct)

  /** Bảng dữ liệu cùng tập hằng hợp với bảng đó. */
  private case class Input(table: String, literals: SqlKind => Seq[String])

  private val Edge = Input("expr_edge", edges)
  private val Mild = Input("expr_mild", mild)

  override def beforeAll(): Unit = {
    super.beforeAll()
    create(Edge, kind => r => {
      if (r.nextInt(3) == 0) randomValue(kind, r) else pick(r, edges(kind))
    })
    create(Mild, kind => r => pick(r, mild(kind)))
  }

  // Một partition để dòng báo lỗi đầu tiên là tất định
  private def create(input: Input, value: SqlKind => Random => String): Unit = {
    val columns = Columns.map { case (name, kind) => TableColumn(name, kind.sql, value(kind)) }
    createData(input.table, valuesQuery(randomFor(0, 0), RowCount, columns), partitions = 1)
  }

  private def projection(input: Input, expressions: Seq[ExprNode], filter: String = ""): String = {
    val columns = expressions.zipWithIndex.map { case (e, i) => s"${e.sql} as e$i" }
    s"select id, ${columns.mkString(", ")} from ${input.table}$filter"
  }

  private def leaves(kind: SqlKind): Seq[ExprNode] =
    Columns.collect { case (name, k) if k == kind => ExprNode(k, Seq(name), Nil) }

  private def batches(
      tally: Tally, input: Input, confs: Seq[(String, String)], stream: Int, count: Int): Unit =
    (0 until count).iterator.takeWhile(_ => !tally.full).foreach { index =>
      val generator = new ExpressionGenerator(randomFor(stream, index), Columns, input.literals)
      val usable = Seq.fill(BatchSize)(generator.root())
        .filter(e => admit(tally, projection(input, Seq(e)), confs))
      if (usable.nonEmpty) batch(tally, input, usable, confs)
    }

  // Gộp nhiều biểu thức một câu cho nhanh. Có lỗi hoặc lệch thì chạy riêng từng biểu thức
  private def batch(
      tally: Tally, input: Input, expressions: Seq[ExprNode],
      confs: Seq[(String, String)]): Unit = {
    val query = projection(input, expressions)
    val checked = examine(query, confs)
    if (checked.forall(c => c.failed || c.difference.nonEmpty)) {
      val found = expressions.count(e => single(tally, input, e, confs))
      // Khi Spark lỗi thì lỗi nào báo trước trong một câu nhiều cột có thể khác nhau
      if (found == 0 && !tally.full) {
        checked.foreach { c =>
          if (!c.failed) c.difference.foreach(record(tally, query, confs, _))
        }
      }
    }
  }

  private def single(
      tally: Tally, input: Input, expression: ExprNode, confs: Seq[(String, String)]): Boolean = {
    def query(e: ExprNode): String = projection(input, Seq(e))
    val differed = !tally.full && differs(query(expression), confs)
    if (differed) {
      val smallest = shrink(expression)(_.smaller(leaves))(e => differs(query(e), confs))
      narrow(tally, input, smallest, confs)
    }
    differed
  }

  // Chia đôi dải id để câu in ra chỉ còn một dòng dữ liệu, kèm giá trị các cột của dòng đó
  private def narrow(
      tally: Tally, input: Input, expression: ExprNode, confs: Seq[(String, String)]): Unit = {
    def query(from: Int, until: Int): String =
      projection(input, Seq(expression), s" where id >= $from and id < $until")
    var low = 0
    var high = RowCount
    val reproducible = differs(query(low, high), confs)
    var found = reproducible
    while (found && high - low > 1) {
      val middle = (low + high) / 2
      if (differs(query(low, middle), confs)) {
        high = middle
      } else if (differs(query(middle, high), confs)) {
        low = middle
      } else {
        found = false
      }
    }
    val sql = if (reproducible) query(low, high) else projection(input, Seq(expression))
    val difference = examine(sql, confs).toOption.flatMap(_.difference)
      .getOrElse("Chạy lại không còn lệch")
    val used = Columns.map(_._1)
      .filter(name => s"\\b$name\\b".r.findFirstIn(expression.sql).isDefined)
    val rows = withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql(s"select id, ${used.mkString(", ")} from ${input.table} " +
        s"where id >= $low and id < $high").take(3)
    }
    record(tally, sql, confs, s"$difference\nDữ liệu: ${rows.mkString(", ")}")
  }

  test("biểu thức ngẫu nhiên giống Spark ở LEGACY") {
    val tally = new Tally
    batches(tally, Edge, Legacy, stream = 1, count = 16)
    finish(tally)
  }

  test("biểu thức ngẫu nhiên giống Spark ở LEGACY khi không sinh mã") {
    val tally = new Tally
    batches(tally, Edge, Legacy ++ Interpreted, stream = 2, count = 8)
    finish(tally)
  }

  test("biểu thức ngẫu nhiên giống Spark ở ANSI, kể cả lỗi") {
    val tally = new Tally
    batches(tally, Mild, Ansi, stream = 3, count = 12)
    batches(tally, Edge, Ansi, stream = 4, count = 4)
    finish(tally)
  }

  test("biểu thức ngẫu nhiên giống Spark ở ANSI khi không sinh mã") {
    val tally = new Tally
    batches(tally, Mild, Ansi ++ Interpreted, stream = 5, count = 5)
    batches(tally, Edge, Ansi ++ Interpreted, stream = 6, count = 2)
    finish(tally)
  }

  test("điều kiện lọc ngẫu nhiên giống Spark") {
    val tally = new Tally
    Seq((Edge, Legacy), (Mild, Ansi)).zipWithIndex.foreach { case ((input, confs), mode) =>
      (0 until 30).iterator.takeWhile(_ => !tally.full).foreach { index =>
        val generator =
          new ExpressionGenerator(randomFor(10 + mode, index), Columns, input.literals)
        def query(e: ExprNode): String = s"select id from ${input.table} where ${e.sql}"
        val predicate = generator.root(Bool)
        if (admit(tally, query(predicate), confs) && differs(query(predicate), confs)) {
          val smallest = shrink(predicate)(_.smaller(leaves))(e => differs(query(e), confs))
          report(tally, query(smallest), confs)
        }
      }
    }
    finish(tally)
  }
}
