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

import java.nio.file.{Files, Paths}

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.{Failure => Failed, Success, Try}

import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, ConvertToLocalRelation,
  NullPropagation}
import org.apache.spark.sql.internal.SQLConf

/**
 * Chạy câu ví dụ của mọi hàm có sẵn khi đã tắt các luật gộp hằng số.
 * Danh sách hàm còn chạy bằng Spark ghi vào `target/function-coverage.txt`.
 */
class FunctionExampleSuite extends NativeEngineTestBase {

  private val expressions = "org.apache.spark.sql.catalyst.expressions."

  // Kết quả đổi theo mỗi lần chạy, hoặc phải nạp thư viện ngoài
  private val unstable = Set("Rand", "Randn", "Uniform", "RandStr", "Shuffle", "Uuid", "Uuid7",
    "CurrentTimestamp", "CurrentTimestampExpressionBuilder", "Now", "NowExpressionBuilder",
    "LocalTimestamp", "LocalTimestampExpressionBuilder", "CurrentTime",
    "CurrentTimeExpressionBuilder", "UnixTimestamp", "AesEncrypt", "CallMethodViaReflection",
    "TryReflect", "FromAvro", "ToAvro", "SchemaOfAvro", "FromProtobuf", "ToProtobuf")
    .map(expressions + _) + "org.apache.spark.sql.catalyst.plans.logical.PythonWorkerLogs"

  private val folding = Seq(ConstantFolding, NullPropagation, ConvertToLocalRelation)
    .map(_.ruleName).mkString(",")

  private val setCommand = """(?i)^set\s+([\w.]+)\s*=\s*(\S+)$""".r
  private val example = """(?s)^(.+?);\n.*$""".r

  test("ví dụ của mọi hàm cho cùng kết quả với Spark") {
    val report = mutable.ArrayBuffer.empty[String]
    val broken = mutable.ArrayBuffer.empty[String]
    val catalog = spark.sessionState.catalog

    spark.sessionState.functionRegistry.listFunction().sortBy(_.funcName).foreach { id =>
      val info = catalog.lookupFunctionInfo(id)
      if (!unstable.contains(info.getClassName)) {
        val confs = mutable.Map(
          SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> folding,
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.PARSE_SQL_ENABLED.key -> "true",
          SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true")
        info.getExamples.split("  > ").foreach {
          case example(sql) => sql.trim match {
            case setCommand(key, value) => confs(key) = value
            case query => Try(compare(query, confs.toSeq)) match {
              case Success((_, plan)) =>
                val missed = fallbacks(plan).filterNot(_.reason == FallbackReason.OPERATOR)
                val status = if (missed.nonEmpty) "SPARK" else {
                  if (nativePlans(plan).isEmpty) "KHONG_CO_RUST" else "RUST"
                }
                report += Seq(status, info.getName, query.replaceAll("\\s+", " "),
                  missed.map(f => s"${f.reason}: ${f.detail}").mkString("; ")).mkString("\t")
              case Failed(e) if e.getMessage != null && e.getMessage.contains("Engine khác") =>
                broken += s"${info.getName}: $query\n${e.getMessage.take(2000)}"
              case Failed(e) =>
                report += Seq("LOI", info.getName, query.replaceAll("\\s+", " "),
                  String.valueOf(e.getMessage).take(200).replaceAll("\\s+", " ")).mkString("\t")
            }
          }
          case _ =>
        }
      }
    }
    Files.write(Paths.get("target", "function-coverage.txt"), report.asJava)
    logWarning(s"${report.count(_.startsWith("RUST"))} trên ${report.size} ví dụ chạy bằng Rust")
    assert(broken.isEmpty, broken.mkString(s"${broken.size} ví dụ khác Spark:\n", "\n\n", ""))
    assert(report.exists(_.startsWith("RUST")), "Không ví dụ nào chạy bằng Rust")
  }
}
