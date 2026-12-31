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

package org.apache.spark.sql.hudi.dataskipping.rules

import org.apache.spark.sql.catalyst.expressions.{Expression, Substring}
import org.apache.spark.sql.hudi.dataskipping.{Increasing, RangeRule, Step}
import org.apache.spark.sql.types.{BinaryType, StringType}

import scala.util.Try

/**
 * Prefix substrings: `Substring` starting at position 1.
 *
 * Shared guard: the input is a default-collation string or binary, the position is constant 1, and
 * the length is a non-null integer constant. A position greater than 1 or negative drops leading
 * characters and breaks ordering (for ex, substring('ab', 2, 1) = 'b' > substring('ba', 2, 1) = 'a').
 * Spark SQL treats position 0 the same as 1, but this rule conservatively matches only position 1.
 * A length that references the column could reverse the ordering (for ex,
 * substring(s, 1, length(s) - 1) maps 'ab' to 'a', but the larger 'b' to '').
 *
 * NOTE: `Left` is not matched: it is RuntimeReplaceable, and the optimizer rewrites `left(s, n)`
 *       into `Substring(s, 1, n)` before filters reach data skipping
 * NOTE: Collated strings (Spark 4) are not matched: prefix truncation does not preserve collation
 *       order (for ex, in UNICODE, "áa" < "ab", but substring("áa", 1, 1) = "á" > "a")
 * NOTE: Lower/Upper are not matched: case folding does not preserve the binary ordering of strings
 *       (for ex, "Zebra" < "apple", but lower("Zebra") = "zebra" > "apple")
 */
object PrefixRule extends RangeRule {

  override def steps(term: Expression): Seq[Step] = term match {
    case Substring(str, pos, len)
      if isByteOrderedInput(str) && intConstant(pos).contains(1) && intConstant(len).isDefined =>
      Seq(Step(term, str, Increasing, fileGuard = None, partial = false))

    case _ => Nil
  }

  // NOTE: Matching the StringType companion excludes collated strings on Spark 4, where StringType
  //       equality includes the collation. Try guards unresolved nodes whose `dataType` throws
  private def isByteOrderedInput(str: Expression): Boolean = Try(str.dataType).toOption.exists {
    case StringType | BinaryType => true
    case _ => false
  }

  // NOTE: Foldable operands evaluate without input, which is how the optimizer folds them into literals
  private def intConstant(expr: Expression): Option[Int] =
    if (expr.foldable) Try(expr.eval()).toOption.collect { case i: Int => i } else None
}
