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

import java.time.Instant

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Cast, DateAddInterval, DateFormatClass}
import org.apache.spark.sql.catalyst.expressions.{Expression, Hour, Minute}
import org.apache.spark.sql.catalyst.expressions.{MonthsBetween, Second, SecondWithFraction}
import org.apache.spark.sql.catalyst.expressions.{Sequence, SubtractTimestamps, TimestampAdd}
import org.apache.spark.sql.catalyst.expressions.{TimestampAddInterval, TimestampAddYMInterval}
import org.apache.spark.sql.catalyst.expressions.TimestampDiff
import org.apache.spark.sql.catalyst.expressions.{TimeZoneAwareExpression, TruncTimestamp}
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types.{DateType, TimestampType}

/** Tìm biểu thức cần múi giờ và lấy quy tắc múi giờ của Java để gửi cho Rust. */
private[sql] object TimeZoneSerde {

  // Chu kỳ 400 năm của lịch Gregory, tính bằng giây
  private val CycleSeconds = 146097L * 86400

  // Phần dư để 400 năm cuối được liệt kê trọn vẹn
  private val MarginSeconds = 2L * 366 * 86400

  /** Múi giờ mà engine cần để tính riêng biểu thức này, None nếu kết quả không phụ thuộc. */
  def zoneId(expr: Expression): Option[String] = expr match {
    case e if MiscMoreSerde.carriesZone(e) => None
    case v: VariantGet => v.timeZoneId
    case e: DateAddInterval if !e.ansiEnabled => e.timeZoneId
    case c: Cast if Cast.needsTimeZone(c.child.dataType, c.dataType) => c.timeZoneId
    case s: Sequence if s.start.dataType == DateType || s.start.dataType == TimestampType =>
      s.timeZoneId
    // TIMESTAMP_NTZ được tính theo UTC nên chỉ đầu vào TIMESTAMP mới cần
    case e: TimeZoneAwareExpression if readsZone(e) &&
        e.children.exists(_.dataType == TimestampType) =>
      e.timeZoneId
    case _ =>
      DateTimeSerde.zoneId(expr)
        .orElse(TimeFormatSerde.zoneId(expr))
        .orElse(TimestampNanosSerde.zoneId(expr))
        .orElse(CsvSerde.zoneId(expr))
  }

  private def readsZone(expr: Expression): Boolean = expr match {
    case _: Hour | _: Minute | _: Second | _: SecondWithFraction => true
    case _: TruncTimestamp | _: TimestampAdd | _: TimestampDiff => true
    case _: MonthsBetween | _: DateFormatClass => true
    case _: TimestampAddInterval | _: TimestampAddYMInterval | _: SubtractTimestamps => true
    case _ => false
  }

  def rules(timeZoneId: String): proto.TimeZoneRules = {
    val zone = DateTimeUtils.getZoneId(timeZoneId).getRules
    val history = zone.getTransitions.asScala.toSeq
    val repeats = history.nonEmpty && !zone.getTransitionRules.isEmpty
    val transitions = if (repeats) {
      // Liệt kê thêm ít nhất một chu kỳ sau lần đổi lịch sử cuối
      val last = history.last.getInstant
      val end = last.getEpochSecond + CycleSeconds + MarginSeconds
      history ++ Iterator
        .iterate(zone.nextTransition(last))(t => zone.nextTransition(t.getInstant))
        .takeWhile(t => t != null && t.getInstant.getEpochSecond <= end)
    } else {
      history
    }
    val initial = history.headOption.map(_.getOffsetBefore)
      .getOrElse(zone.getOffset(Instant.EPOCH))

    val builder = proto.TimeZoneRules.newBuilder()
      .addOffsets(initial.getTotalSeconds)
      .setRepeats(repeats)
    transitions.foreach { t =>
      builder.addTransitions(t.getInstant.getEpochSecond)
      builder.addOffsets(t.getOffsetAfter.getTotalSeconds)
    }
    builder.build()
  }
}
