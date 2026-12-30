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

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{CodegenObjectFactoryMode, Expression}
import org.apache.spark.sql.catalyst.expressions.{LeafExpression, With}
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, NullType}
import org.apache.spark.sql.vectorized.ColumnVector

/**
 * Sinh `HostLoop` cho một biểu thức: đọc thẳng cột, tính và ghi thẳng vào `writer`, không đi qua
 * đối tượng dòng nào.
 */
private[nativeengine] object HostLoopCompiler extends Logging {

  /** None khi biểu thức cần cả dòng để tính, hoặc mã sinh ra quá dài để JIT biên dịch. */
  def create(
      body: Expression,
      inputTypes: Seq[DataType],
      writer: Class[_]): Option[HostLoop] = {
    val generates = classOf[DirectColumnWriter].isAssignableFrom(writer) &&
      body.dataType != NullType && !body.exists(needsRow) &&
      SQLConf.get.codegenFactoryMode != CodegenObjectFactoryMode.NO_CODEGEN
    if (generates) {
      try {
        compile(body, inputTypes, writer)
      } catch {
        case NonFatal(e) =>
          logWarning("Không sinh được vòng lặp cho biểu thức, tính theo từng dòng", e)
          None
      }
    } else {
      None
    }
  }

  /** Biểu thức tự gọi `eval` với dòng đang tính, mà vòng lặp này không có dòng nào. */
  private def needsRow(expr: Expression): Boolean = expr match {
    case _: LeafExpression => false
    case _: CodegenFallback | _: With => true
    case _ => false
  }

  private def compile(
      body: Expression,
      inputTypes: Seq[DataType],
      writer: Class[_]): Option[HostLoop] = {
    val ctx = new CodegenContext
    val index = ctx.freshName("index")
    val columns = inputTypes.map(_ => ctx.freshName("column"))
    val inputs = columns.zip(inputTypes).map { case (column, dataType) =>
      read(ctx, column, index, dataType)
    }
    ctx.INPUT_ROW = null
    // Mã đọc cột được đặt ở đầu vòng lặp nên biểu thức chỉ dùng tên biến
    ctx.currentVars = inputs.map(_.copy(code = EmptyBlock))
    val shared = if (SQLConf.get.subexpressionEliminationEnabled) {
      ctx.subexpressionEliminationForWholeStageCodegen(Seq(body))
    } else {
      SubExprCodes(Map.empty, Seq.empty)
    }
    val result = ctx.withSubExprEliminationExprs(shared.states)(Seq(body.genCode(ctx))).head
    val sharedCode = ctx.evaluateSubExprEliminationState(shared.states.values)
    val vector = classOf[ColumnVector].getName
    val declared = columns.zipWithIndex.map { case (column, i) =>
      s"final $vector $column = columns[$i];"
    }

    val source =
      s"""
         |public Object generate(Object[] references) {
         |  return new GeneratedHostLoop(references);
         |}
         |
         |final class GeneratedHostLoop extends ${classOf[HostLoop].getName} {
         |  private Object[] references;
         |  ${ctx.declareMutableStates()}
         |
         |  public GeneratedHostLoop(Object[] references) {
         |    this.references = references;
         |    ${ctx.initMutableStates()}
         |  }
         |
         |  public void run($vector[] columns, int rows, Object target) {
         |    ${declared.mkString("\n")}
         |    final ${writer.getName} out = (${writer.getName}) target;
         |    for (int $index = 0; $index < rows; $index++) {
         |      enter($index);
         |      ${inputs.map(_.code).mkString("\n")}
         |      $sharedCode
         |      ${result.code}
         |      leave();
         |      if (${result.isNull}) {
         |        out.appendNull($index);
         |      } else {
         |        out.put($index, ${result.value});
         |      }
         |    }
         |  }
         |
         |  ${ctx.declareAddedFunctions()}
         |}
       """.stripMargin
    val code = CodeFormatter.stripOverlappingComments(
      new CodeAndComment(source, ctx.getPlaceHolderToComments()))
    val (generated, stats) = CodeGenerator.compile(code)
    Option.when(stats.maxMethodCodeSize <= CodeGenerator.DEFAULT_JVM_HUGE_METHOD_LIMIT) {
      generated.generate(ctx.references.toArray).asInstanceOf[HostLoop]
    }
  }

  private def read(
      ctx: CodegenContext,
      column: String,
      index: String,
      dataType: DataType): ExprCode = {
    val isNull = JavaCode.isNullVariable(ctx.freshName("isNull"))
    val value = JavaCode.variable(ctx.freshName("value"), dataType)
    val code = code"""
      boolean $isNull = $column.isNullAt($index);
      ${CodeGenerator.javaType(dataType)} $value = $isNull ?
        ${CodeGenerator.defaultValue(dataType)} :
        (${CodeGenerator.getValueFromVector(column, dataType, index)});
    """
    ExprCode(code, isNull, value)
  }
}
