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

package org.apache.spark.sql.nativeengine.serde

import scala.util.control.ControlThrowable

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Biểu thức chính quy. Mẫu Java được viết lại theo danh sách cho phép, còn lại để Spark chạy. */
private[sql] object RegexSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: RLike =>
      select(expr, parse(e.right).map(p => native(RLIKE, p.render(markEnds = false))))
    case e: RegExpExtract => select(expr, extract(e))
    case e: RegExpReplace => select(expr, replace(e))
    case GetArrayItem(split: StringSplit, Literal(index: Int, IntegerType), false)
        if index >= 0 =>
      select(expr, splitItem(split, index))
    // Số thứ tự 0 luôn báo lỗi, số âm đếm từ cuối
    case ElementAt(split: StringSplit, Literal(index: Int, IntegerType), None, false)
        if index != 0 =>
      select(expr, splitItem(split, if (index > 0) index - 1 else index))
    // Dạng Spark sinh ra từ regexp_count
    case Size(all: RegExpExtractAll, false) =>
      all.idx match {
        case Literal(0, IntegerType) =>
          select(expr, parse(all.regexp).filterNot(_.nullable).map { p =>
            native(REGEXP_COUNT, p.render(markEnds = true),
              args = Some(Seq(all.subject, all.regexp)))
          })
        case _ => None
      }
    case _ => None
  }

  private def extract(e: RegExpExtract): Option[NativeFunction] = e.idx match {
    case Literal(group: Int, IntegerType) =>
      parse(e.regexp)
        .filter(p => group >= 0 && group <= p.groups && (group == 0 || p.keepsGroups))
        .map(p => native(REGEXP_EXTRACT, p.render(markEnds = true)))
    case _ => None
  }

  private def replace(e: RegExpReplace): Option[NativeFunction] = e.pos match {
    case Literal(1, IntegerType) =>
      for {
        p <- parse(e.regexp) if !p.nullable
        text <- constant(e.rep)
        replacement <- translateReplacement(text, p.groups)
        if !replacement._2 || p.keepsGroups
      } yield native(REGEXP_REPLACE, p.render(markEnds = true), escape = replacement._1)
    case _ => None
  }

  private def splitItem(split: StringSplit, index: Int): Option[NativeFunction] =
    split.limit match {
      case Literal(limit: Int, IntegerType) =>
        parse(split.regex).filterNot(_.nullable).map { p =>
          native(SPLIT_ITEM, p.render(markEnds = true),
            count = limit, args = Some(Seq(split.str)), index = index)
        }
      case _ => None
    }

  /** Mẫu đã viết lại cho split, None khi mẫu khớp được chuỗi rỗng hoặc ngoài danh sách. */
  private[serde] def splitPattern(expr: Expression): Option[String] =
    parse(expr).filterNot(_.nullable).map(_.render(markEnds = true))

  /** Mẫu chỉ dùng để tìm vị trí bắt đầu, None khi ngoài danh sách. */
  private[serde] def searchPattern(expr: Expression): Option[String] =
    parse(expr).map(_.render(markEnds = false))

  /** Mẫu để lặp lấy một nhóm, None khi nhóm sai hoặc hai bên có thể khác nhau. */
  private[serde] def groupPattern(expr: Expression, group: Int): Option[String] =
    parse(expr)
      .filter(p => !p.nullable && group >= 0 && group <= p.groups && (group == 0 || p.keepsGroups))
      .map(_.render(markEnds = true))

  private def select(expr: Expression, chosen: Option[NativeFunction]): FunctionSerde.Selected =
    Some(chosen.toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName)))

  private def native(
      function: Function,
      pattern: String,
      escape: String = "",
      count: Int = 0,
      args: Option[Seq[Expression]] = None,
      index: Int = 0): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = escape, unit = "", seed = 0L,
      count = count, args = args, pattern = pattern, index = index)

  private def constant(expr: Expression): Option[String] = expr match {
    case Literal(value: UTF8String, _: StringType) => Some(value.toString)
    case _ => None
  }

  private def parse(expr: Expression): Option[Parsed] = constant(expr).flatMap(translate)

  /** Đổi chuỗi thay của Java sang dạng engine đọc. Giá trị thứ hai: có tham chiếu nhóm từ 1. */
  private def translateReplacement(text: String, groups: Int): Option[(String, Boolean)] = {
    val out = new StringBuilder
    var usesGroups = false
    var valid = true
    var i = 0
    def digit(at: Int): Int =
      if (at < text.length && text.charAt(at) >= '0' && text.charAt(at) <= '9') {
        text.charAt(at) - '0'
      } else {
        -1
      }
    def literal(c: Char): Unit = {
      if (c == '$') out.append('$')
      out.append(c)
    }
    while (valid && i < text.length) {
      text.charAt(i) match {
        case '\\' if i + 1 < text.length =>
          literal(text.charAt(i + 1))
          i += 2
        case '$' if digit(i + 1) >= 0 =>
          var group = digit(i + 1)
          i += 2
          // Java nhận thêm chữ số khi số nhóm vẫn còn tồn tại
          while (digit(i) >= 0 && group * 10L + digit(i) <= groups) {
            group = group * 10 + digit(i)
            i += 1
          }
          valid = group <= groups
          usesGroups ||= group > 0
          out.append('$').append('{').append(group).append('}')
        // Các dạng còn lại Java báo lỗi, hoặc là tên nhóm
        case '\\' | '$' => valid = false
        case c =>
          literal(c)
          i += 1
      }
    }
    if (valid) Some((out.toString, usesGroups)) else None
  }

  // Phân tích mẫu

  /** Các khoảng code point, đã sắp xếp và không chồng nhau. */
  private type CharSet = Vector[(Int, Int)]

  private sealed trait Node
  private case class Chars(set: CharSet) extends Node
  private case object Start extends Node
  private case object TextEnd extends Node
  /** `$` và `\Z`: cuối chuỗi hoặc trước ký tự xuống dòng cuối cùng. */
  private case object LineEnd extends Node
  private case class Group(alternatives: Vector[Vector[Node]], capture: Boolean) extends Node
  /** `max` bằng -1 là không giới hạn. */
  private case class Repeat(node: Node, min: Int, max: Int, reluctant: Boolean) extends Node

  private object Rejected extends ControlThrowable

  private val MaxPatternLength = 500
  private val MaxDepth = 10
  private val MaxRepeat = 1000
  private val MaxGroupRepeat = 16
  private val MaxWeight = 1000L
  private val MaxRanges = 64
  private val MaxCodePoint = Character.MAX_CODE_POINT

  private val Flags = "^\\(\\?(i|s|is|si)\\)".r
  private val Quantifiers = "*+?{"
  private val HexDigits = "0123456789abcdefABCDEF"

  private val Digits: CharSet = Vector(('0', '9'))
  private val Words: CharSet = Vector(('0', '9'), ('A', 'Z'), ('_', '_'), ('a', 'z'))
  private val Spaces: CharSet = Vector((9, 13), (32, 32))
  private val LineTerminators: CharSet =
    Vector((10, 10), (13, 13), (0x85, 0x85), (0x2028, 0x2029))

  private def require(condition: Boolean): Unit = if (!condition) throw Rejected

  private def normalize(ranges: Seq[(Int, Int)]): CharSet =
    ranges.sorted.foldLeft(Vector.empty[(Int, Int)]) {
      case (done :+ ((low, high)), (from, to)) if from <= high + 1 =>
        done :+ ((low, math.max(high, to)))
      case (done, range) => done :+ range
    }

  private def complement(set: CharSet): CharSet = {
    val starts = 0 +: set.map(_._2 + 1)
    val ends = set.map(_._1 - 1) :+ MaxCodePoint
    starts.zip(ends).filter { case (from, to) => from <= to }
  }

  /** (?i) của Java chỉ đổi hoa thường trong ASCII. */
  private def foldAscii(set: CharSet): CharSet = {
    def shifted(first: Int, last: Int, delta: Int): Seq[(Int, Int)] = set.collect {
      case (from, to) if from <= last && to >= first =>
        (math.max(from, first) + delta, math.min(to, last) + delta)
    }
    normalize(set ++ shifted('A', 'Z', 32) ++ shifted('a', 'z', -32))
  }

  private def predefined(name: Int): CharSet = {
    val set = Character.toLowerCase(name) match {
      case 'd' => Digits
      case 'w' => Words
      case _ => Spaces
    }
    if (Character.isUpperCase(name)) complement(set) else set
  }

  private def chars(set: CharSet): Chars = {
    // Java có thể khớp nửa sau của cặp surrogate, chỉ vô hại khi tập chứa mọi ký tự ngoài BMP
    val lowSurrogate = set.exists { case (from, to) => from <= 0xDFFF && to >= 0xDC00 }
    require(!lowSurrogate || set.exists { case (from, to) =>
      from <= 0x10000 && to == MaxCodePoint
    })
    val scalar = set.flatMap { case (from, to) =>
      Seq((from, math.min(to, 0xD7FF)), (math.max(from, 0xE000), to)).filter(r => r._1 <= r._2)
    }
    require(scalar.nonEmpty && scalar.length <= MaxRanges)
    Chars(scalar)
  }

  private class Parser(pattern: Array[Int], ignoreCase: Boolean, dotAll: Boolean) {
    private var pos = 0
    var groups = 0

    private def peek(offset: Int = 0): Int =
      if (pos + offset < pattern.length) pattern(pos + offset) else -1

    private def next(): Int = {
      require(pos < pattern.length)
      pos += 1
      pattern(pos - 1)
    }

    private def eat(c: Char): Boolean = {
      val found = peek() == c
      if (found) pos += 1
      found
    }

    def parseAll(): Vector[Vector[Node]] = {
      val result = alternatives(0)
      require(pos == pattern.length)
      result
    }

    private def alternatives(depth: Int): Vector[Vector[Node]] = {
      var result = Vector(sequence(depth))
      while (eat('|')) result :+= sequence(depth)
      result
    }

    private def sequence(depth: Int): Vector[Node] = {
      var items = Vector.empty[Node]
      while (pos < pattern.length && peek() != '|' && peek() != ')') {
        val atoms = atom(depth)
        require(atoms.nonEmpty)
        items = items ++ atoms.init :+ quantified(atoms.last)
      }
      require(items.nonEmpty)
      items
    }

    private def atom(depth: Int): Seq[Node] = next() match {
      case '(' =>
        require(depth < MaxDepth)
        val capture = !eat('?')
        if (capture) groups += 1 else require(eat(':'))
        val body = alternatives(depth + 1)
        require(eat(')'))
        Seq(Group(body, capture))
      case '[' => Seq(characterClass())
      case '.' =>
        Seq(chars(if (dotAll) Vector((0, MaxCodePoint)) else complement(LineTerminators)))
      case '^' => Seq(Start)
      case '$' => Seq(LineEnd)
      case '\\' => escape()
      case c if Quantifiers.indexOf(c) >= 0 => throw Rejected
      case c => Seq(literal(c))
    }

    private def literal(c: Int): Chars = {
      val set = Vector((c, c))
      chars(if (ignoreCase) foldAscii(set) else set)
    }

    private def escape(): Seq[Node] = next() match {
      case c if "dDwWsS".indexOf(c) >= 0 => Seq(chars(predefined(c)))
      case 'A' => Seq(Start)
      case 'z' => Seq(TextEnd)
      case 'Z' => Seq(LineEnd)
      case 'Q' => quoted()
      case c => Seq(literal(escaped(c)))
    }

    /** Ký tự mà một chuỗi thoát đại diện, dùng chung trong và ngoài lớp ký tự. */
    private def escaped(c: Int): Int = c match {
      case 't' => '\t'
      case 'n' => '\n'
      case 'r' => '\r'
      case 'f' => '\f'
      case 'x' => hex(2)
      case 'u' =>
        val value = hex(4)
        require(!Character.isSurrogate(value.toChar))
        value
      case _ =>
        // Java coi dấu câu ASCII sau dấu gạch ngược là chính nó
        require(c < 128 && !Character.isLetterOrDigit(c))
        c
    }

    private def hex(length: Int): Int =
      (0 until length).foldLeft(0) { (value, _) =>
        val c = next()
        require(HexDigits.indexOf(c) >= 0)
        value * 16 + Character.digit(c, 16)
      }

    private def quoted(): Seq[Node] = {
      var result = Vector.empty[Node]
      while (pos < pattern.length && !(peek() == '\\' && peek(1) == 'E')) {
        result :+= literal(next())
      }
      pos = math.min(pos + 2, pattern.length)
      result
    }

    private def characterClass(): Chars = {
      val negated = eat('^')
      require(peek() != ']')
      var ranges = Vector.empty[(Int, Int)]
      var first = true
      // Đứng ngay sau một khoảng hay lớp viết tắt thì dấu trừ là ký tự thường
      var complete = false
      while (!eat(']')) {
        if (peek() == '\\' && peek(1) >= 0 && "dDwWsS".indexOf(peek(1)) >= 0) {
          ranges ++= predefined(peek(1))
          pos += 2
          complete = true
        } else if (peek() == '-') {
          require((first || complete || peek(1) == ']') && peek(1) != '-')
          ranges :+= (('-'.toInt, '-'.toInt))
          pos += 1
          complete = false
        } else {
          val low = classChar()
          complete = peek() == '-' && peek(1) != ']'
          if (complete) {
            pos += 1
            require(peek() != '-')
            val high = classChar()
            require(low <= high)
            ranges :+= ((low, high))
          } else {
            ranges :+= ((low, low))
          }
        }
        first = false
      }
      val set = normalize(ranges)
      val folded = if (ignoreCase) foldAscii(set) else set
      chars(if (negated) complement(folded) else folded)
    }

    // Lớp lồng nhau và phép giao không được hỗ trợ
    private def classChar(): Int = next() match {
      case '\\' => escaped(next())
      case c =>
        require(c != '[' && !(c == '&' && peek() == '&'))
        c
    }

    private def number(): Int = {
      var value = 0
      val begin = pos
      while (peek() >= '0' && peek() <= '9') {
        value = value * 10 + (next() - '0')
        require(value <= MaxRepeat)
      }
      require(pos > begin)
      value
    }

    private def quantified(node: Node): Node = {
      val c = peek()
      if (c < 0 || Quantifiers.indexOf(c) < 0) {
        node
      } else {
        pos += 1
        val (min, max) = c match {
          case '*' => (0, -1)
          case '+' => (1, -1)
          case '?' => (0, 1)
          case _ =>
            val low = number()
            val high = if (!eat(',')) low else if (peek() == '}') -1 else number()
            require(eat('}') && high != 0 && (high < 0 || low <= high))
            (low, high)
        }
        val reluctant = eat('?')
        // Lượng từ chiếm hữu và lượng từ chồng nhau
        require(peek() < 0 || Quantifiers.indexOf(peek()) < 0)
        node match {
          case _: Chars =>
          // Lặp nhóm có thể khớp rỗng thì hai bên cho kết quả khác nhau
          case g: Group =>
            require(!nullable(g) && min <= MaxGroupRepeat && max <= MaxGroupRepeat)
          case _ => throw Rejected
        }
        Repeat(node, min, max, reluctant)
      }
    }
  }

  // Phân tích cây

  private def nullable(node: Node): Boolean = node match {
    case _: Chars => false
    case Start | TextEnd | LineEnd => true
    case Group(alternatives, _) => alternatives.exists(_.forall(nullable))
    case Repeat(inner, min, _, _) => min == 0 || nullable(inner)
  }

  private def exists(node: Node, test: Node => Boolean): Boolean = test(node) || (node match {
    case Group(alternatives, _) => alternatives.exists(_.exists(exists(_, test)))
    case Repeat(inner, _, _, _) => exists(inner, test)
    case _ => false
  })

  private def hasCapture(node: Node): Boolean = exists(node, {
    case Group(_, capture) => capture
    case _ => false
  })

  private def weight(node: Node): Long = node match {
    case Group(alternatives, _) => alternatives.map(_.map(weight).sum).sum
    case Repeat(inner, min, max, _) => weight(inner) * (if (max < 0) min + 1 else max)
    case _ => 1L
  }

  /** Mọi ký tự có thể là ký tự cuối cùng mà chuỗi nút này nuốt. */
  private def lastChars(nodes: Vector[Node]): CharSet = {
    val (optional, rest) = nodes.reverse.span(nullable)
    (optional ++ rest.take(1)).flatMap(lastCharsOf)
  }

  private def lastCharsOf(node: Node): CharSet = node match {
    case Chars(set) => set
    case Group(alternatives, _) => alternatives.flatMap(lastChars)
    case Repeat(inner, _, _, _) => lastCharsOf(inner)
    case _ => Vector.empty
  }

  private def contains(set: CharSet, c: Char): Boolean =
    set.exists { case (from, to) => from <= c && c <= to }

  /** `$` chỉ được đứng cuối một nhánh ngoài cùng, và không được khớp vào giữa \r và \n. */
  private def checkLineEnd(alternative: Vector[Node]): Unit = {
    val body = if (alternative.last == LineEnd) alternative.init else alternative
    require(!body.exists(exists(_, _ == LineEnd)))
    if (alternative.last == LineEnd && contains(lastChars(body), '\r')) {
      // Lượng từ tham lam nuốt được \n luôn thử đi tới cuối chuỗi trước
      require(body.lastOption.exists {
        case Repeat(Chars(set), _, -1, false) => contains(set, '\n')
        case _ => false
      })
    }
  }

  private case class Parsed(alternatives: Vector[Vector[Node]], groups: Int) {

    def nullable: Boolean = alternatives.exists(_.forall(RegexSerde.nullable))

    /** Số thứ tự và giá trị các nhóm của Java dùng được nguyên vẹn ở engine. */
    def keepsGroups: Boolean = {
      // Java và crate regex có thể giữ giá trị nhóm khác nhau khi lặp
      val repeated = alternatives.exists(_.exists(exists(_, {
        case Repeat(g: Group, _, max, _) => (max < 0 || max > 1) && hasCapture(g)
        case _ => false
      })))
      // Nhóm đánh dấu của `$` không được đứng trước nhóm của người dùng
      val shifted = alternatives.indices.exists { i =>
        alternatives(i).last == LineEnd &&
          alternatives.drop(i + 1).exists(_.exists(hasCapture))
      }
      !repeated && !shifted
    }

    /** `markEnds`: đánh dấu điểm cuối thật của `$`, cần khi kết quả phụ thuộc đoạn khớp. */
    def render(markEnds: Boolean): String =
      alternatives.zipWithIndex.map { case (nodes, i) =>
        nodes.map(emit(_, if (markEnds) s"?P<t$i>" else "?:")).mkString
      }.mkString("|")
  }

  private def codePoint(c: Int): String = s"\\x{${Integer.toHexString(c)}}"

  private def emit(node: Node, endGroup: String): String = node match {
    case Chars(Vector((from, to))) if from == to => codePoint(from)
    case Chars(set) =>
      set.map { case (from, to) => codePoint(from) + "-" + codePoint(to) }.mkString("[", "", "]")
    case Start => "\\A"
    case TextEnd => "\\z"
    case LineEnd =>
      val single = LineTerminators.map { case (from, to) =>
        if (from == to) codePoint(from) else codePoint(from) + codePoint(to)
      }.mkString("[", "", "]")
      s"($endGroup(?:${codePoint('\r')}${codePoint('\n')}|$single)?)\\z"
    case Group(alternatives, capture) =>
      alternatives.map(_.map(emit(_, endGroup)).mkString)
        .mkString(if (capture) "(" else "(?:", "|", ")")
    case Repeat(inner, min, max, reluctant) =>
      val bounds = if (max < 0) s"{$min,}" else s"{$min,$max}"
      emit(inner, endGroup) + bounds + (if (reluctant) "?" else "")
  }

  private def translate(pattern: String): Option[Parsed] = {
    val flags = Flags.findPrefixMatchOf(pattern)
    val body = pattern.substring(flags.fold(0)(_.end))
    val has = (flag: Char) => flags.exists(_.group(1).indexOf(flag) >= 0)
    try {
      require(pattern.length <= MaxPatternLength)
      val parser = new Parser(body.codePoints().toArray, has('i'), has('s'))
      val alternatives = parser.parseAll()
      alternatives.foreach(checkLineEnd)
      require(alternatives.map(_.map(weight).sum).sum <= MaxWeight)
      Some(Parsed(alternatives, parser.groups))
    } catch {
      case Rejected => None
    }
  }
}
