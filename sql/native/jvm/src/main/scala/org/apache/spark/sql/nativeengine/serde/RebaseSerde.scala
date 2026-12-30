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

import java.util.TimeZone

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.util.RebaseDateTime
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.util.Utils

/** Chế độ đổi lịch lúc đọc file và bảng múi giờ mà engine xin, xem `rebase.rs`. */
private[sql] object RebaseSerde {

  /** Đứng trước tên múi giờ trong lý do từ chối file, tên rỗng là múi giờ mặc định. */
  private val ZoneRequest = "rebase-zone:"

  private lazy val tables =
    RebaseDateTime.loadRebaseRecords("julian-gregorian-rebase-micros.json")

  /** None khi Spark đang test với việc đổi lịch bị tắt, lúc đó engine chỉ nhận file lịch mới. */
  def read(datetimeMode: String, int96Mode: String): Option[proto.RebaseRead] = {
    val disabled = Utils.isTesting &&
      SQLConf.get.getConfString("spark.test.forceNoRebase", "") == "true"
    Option.when(!disabled) {
      proto.RebaseRead.newBuilder()
        .setDatetimeMode(mode(datetimeMode))
        .setInt96Mode(mode(int96Mode))
        .setLastSwitchMicros(RebaseDateTime.lastSwitchJulianTs)
        .build()
    }
  }

  // Chuỗi lạ để UNSPECIFIED, engine giao file cho Spark để báo đúng lỗi
  private def mode(name: String): proto.RebaseMode = name match {
    case "EXCEPTION" => proto.RebaseMode.REBASE_MODE_EXCEPTION
    case "CORRECTED" => proto.RebaseMode.REBASE_MODE_CORRECTED
    case "LEGACY" => proto.RebaseMode.REBASE_MODE_LEGACY
    case _ => proto.RebaseMode.REBASE_MODE_UNSPECIFIED
  }

  /** Kế hoạch kèm bảng múi giờ engine xin. None khi file bị từ chối vì lý do khác. */
  def withTable(plan: Array[Byte], reason: String): Option[Array[Byte]] = {
    val at = reason.indexOf(ZoneRequest)
    if (at < 0) {
      None
    } else {
      val fragment = proto.PlanFragment.parseFrom(plan)
      attach(fragment.getRoot, table(reason.substring(at + ZoneRequest.length)))
        .map(root => fragment.toBuilder.setRoot(root).build().toByteArray)
    }
  }

  private def table(requested: String): proto.RebaseTable = {
    // Cùng múi giờ mặc định như `RebaseSpec.timeZone` của Spark trên executor
    val zone = if (requested.isEmpty) TimeZone.getDefault.getID else requested
    val builder = proto.RebaseTable.newBuilder().setZone(zone)
    // Múi giờ không có trong bảng thì gửi bảng rỗng, engine sẽ giao file cho Spark
    tables.get(zone).foreach { info =>
      info.switches.foreach(value => builder.addSwitches(value))
      info.diffs.foreach(value => builder.addDiffs(value))
    }
    builder.build()
  }

  /** Gắn bảng vào lá đọc file. Lá đã có bảng thì trả None để không mở lại mãi. */
  private def attach(
      operator: proto.Operator,
      table: proto.RebaseTable): Option[proto.Operator] = {
    if (operator.hasParquetScan) {
      val scan = operator.getParquetScan
      Option.when(scan.hasRebase && !scan.getRebase.hasTable) {
        val rebase = scan.getRebase.toBuilder.setTable(table)
        operator.toBuilder.setParquetScan(scan.toBuilder.setRebase(rebase)).build()
      }
    } else if (operator.hasAvroScan) {
      val scan = operator.getAvroScan
      Option.when(scan.hasRebase && !scan.getRebase.hasTable) {
        val rebase = scan.getRebase.toBuilder.setTable(table)
        operator.toBuilder.setAvroScan(scan.toBuilder.setRebase(rebase)).build()
      }
    } else {
      operator.getChildrenList.asScala.iterator.zipWithIndex
        .flatMap { case (child, i) =>
          attach(child, table).map(patched => operator.toBuilder.setChildren(i, patched).build())
        }
        .nextOption()
    }
  }
}
