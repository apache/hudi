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

package org.apache.spark.sql.hudi.command

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{ConditionalExpression, Expression, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodeGenerator, ExprCode}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.types.DataType

/**
 * Evaluates [[child]] to null when its evaluation throws, like Spark's `TryEval`. Unlike `TryEval`,
 * no optimizer rule rewrites it, so the whole of [[child]] stays guarded (e.g. `PushFoldableIntoBranches`
 * pushes `TryEval` into the branches of a CASE or IF and leaves the branch conditions unguarded).
 *
 * It is a [[ConditionalExpression]] without an input it always evaluates, so that subexpression elimination, which
 * Spark 4 also runs on a filter, does not evaluate a subexpression of [[child]] ahead of it, outside of its guard.
 */
case class HoodieTryEval(child: Expression) extends UnaryExpression with ConditionalExpression {

  override def alwaysEvaluatedInputs: Seq[Expression] = Seq.empty

  override def branchGroups: Seq[Seq[Expression]] = Seq.empty

  // Declared by Spark 4 only, so not an override in Spark 3
  def withNewAlwaysEvaluatedInputs(alwaysEvaluatedInputs: Seq[Expression]): HoodieTryEval = this

  override def dataType: DataType = child.dataType

  override def nullable: Boolean = true

  override def eval(input: InternalRow): Any = {
    try {
      child.eval(input)
    } catch {
      case _: Exception => null
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val childGen = child.genCode(ctx)
    ev.copy(code =
      code"""
        boolean ${ev.isNull} = true;
        ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        try {
          ${childGen.code}
          ${ev.isNull} = ${childGen.isNull};
          ${ev.value} = ${childGen.value};
        } catch (Exception e) {
        }""")
  }

  override def prettyName: String = "hoodie_try_eval"

  override protected def withNewChildInternal(newChild: Expression): HoodieTryEval = copy(child = newChild)
}
